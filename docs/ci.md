# GitHub-hosted CI runners

OutpostNet is **PUBLIC** and stays on GitHub-hosted runners. Standard
GitHub-hosted runners are free for public repositories. The repository
variables `CI_RUNS_ON` and `QUAL_RUNS_ON` have been deleted; keep both unset.

Ordinary PR/push jobs use `${{ fromJSON(vars.CI_RUNS_ON || '"ubuntu-latest"') }}`.
Qualification, benchmark and stress jobs use `${{ fromJSON(vars.QUAL_RUNS_ON || '"ubuntu-latest"') }}`.
Both selectors therefore fall back to `ubuntu-latest`. Each job logs its
runner name and platform. Release workflows also stay on `ubuntu-latest`.

**Never route this public repository to the self-hosted ARC runner group.**
Its privileged host must not be exposed to untrusted fork-PR code. Do not set
either variable to `"self-hosted"` or any ARC selector, and do not enable public
repository access to that runner group. The shared ARC configuration used by
private repositories does not apply to OutpostNet.

## Capacity and cancellation

The full-suite, share-stress and startup matrices retain `max-parallel: 1`;
workflow concurrency groups cancel superseded ordinary PR/push runs for the
same PR or branch and event. Manual qualification groups also include the
qualification type and, for share stress, the requested count and mode, so
different batches on one ref run side by side. Manual and scheduled runs do
not cancel an in-progress run. Identical batches share a group and queue;
GitHub keeps at most one pending run per group, replacing an older pending
run if another identical batch is submitted. See [GitHub's concurrency rules](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency).
Go commands limit compilation parallelism and use `GOMAXPROCS=2`.
There is no Mac runner or Mac host lock.

To smoke-test concurrency on a PR branch, submit these two different types
back to back with the same `--ref`:

```sh
gh workflow run ci.yml -R outpostos/OutpostNet --ref <branch> \
  -f qualification=share-stress -f share_count=1 -f share_mode=normal
gh workflow run ci.yml -R outpostos/OutpostNet --ref <branch> \
  -f qualification=dispatch-comparison -f dispatch_runner=hosted
gh run list -R outpostos/OutpostNet --workflow ci.yml --branch <branch>
```

Confirm both jobs overlap on hosted runners and neither run is cancelled.
While the ordinary PR job is running, push a documentation update: its old
run must be cancelled and the new run must complete its ordinary checks.
Retain the run URLs and conclusions on the PR. The one-attempt share run is
routing smoke only; dispatch comparison keeps its fixed 50 + 50 attempts.

## Linux gates and tools

Ordinary hosted CI runs formatting, Python tooling checks, all-package build,
vet, complete HTTP and agent race suites, real chrony/NTS/config parsing, and
the Linux amd64 agent build. Linux gates run without Mac skip guards. Missing
capability failures must be reported with the gate name and concrete reason
as **SKIPPED**, never as passing evidence.

Jobs prefer preinstalled tools and install chrony with apt if necessary,
checking passwordless sudo before falling back to root execution. Hosted
jobs do not receive the ARC proxy. `setup-go` restores dependency caches;
private module credentials and Git/SSH configuration stay in job temporary
storage and are removed by always-run cleanup. Short Unix socket paths point
into runner temporary storage and are cleaned up after each job.

## Keep hosted routing

Both variables are already deleted. Verify with
`gh variable list -R outpostos/OutpostNet`. If either is recreated, remove it
in Settings → Secrets and variables → Actions → Variables, or run the
corresponding command:

```sh
gh variable delete CI_RUNS_ON -R outpostos/OutpostNet
gh variable delete QUAL_RUNS_ON -R outpostos/OutpostNet
```

Keep both variables absent so ordinary CI and qualification use
`ubuntu-latest`. There is no ARC opt-in for this public repository.

## Timing evidence

`hack/local-test-gate.py` retains original command outcomes and all load
samples. Timing counts only when every sample is readable, finite and strictly
**load < nproc**. Equal, higher or unknown load makes timing **INVALID**.
Ordinary CI preserves functional failures while reporting invalid timing;
qualification fails on invalid timing. Logs and classification reports are
uploaded before cleanup. Failed attempts are not retried to obtain a pass.

## Qualification dispatch

The normal PR matrix runs both HTTP and agent race suites and real chrony NTS
integration. Manual/nightly jobs use QUAL_RUNS_ON and keep their full batches.
Use `--ref <branch>` with `gh workflow run ci.yml` and one of
`-f qualification=agent-ten`, `share-stress`, `startup-interleaved`,
`startup-trace`, `startup-resident`, or `startup-recovery`. NET-117 attribution
uses `gh workflow run net117.yml --ref <branch>`.

NET-119F's `dispatch-comparison` mode keeps 50 main/PR pairs with fresh
sockets and unchanged 5 ms/16 MiB gates. It pins main's peer source at
`f5f60dc`, defaults to `QUAL_RUNS_ON`, and accepts `dispatch_runner=hosted`.
It builds only `pkg/peer`, without private OutpostRange access, and records
source revisions, compiler, CPU count, binary hashes and every attempt.
Neither failed assertions nor invalid timing become passes; there are no
retries within the batch.

Share stress defaults to 2,000 attempts in both normal and contended modes.
`-f qualification=share-stress -f share_count=1 -f share_mode=all` is a small
routing smoke that exercises CPU affinity too; it does not qualify the full
batch. Chrony uses the preinstalled tools, with proxy-aware apt only as a
fallback. Integration uses `TMPDIR=/tmp` for chronyc socket length limits.

Private Go fetches use Git's promisor remote with `blob:none`: commit history
remains available, and file blobs are fetched when Go archives the pinned
module. This avoids downloading obsolete evidence blobs from the entire Range
history. The local Git-server regression test checks that module hashes match
an ordinary fetch. Go's normal `go.sum` checks remain enabled.

Hosted private Git fetches use direct SSH with pinned GitHub host keys and
the read-only deploy key. The retained proxy helper supports HTTP CONNECT to
`ssh.github.com:443` when a proxy is supplied; this does not authorize ARC
routing for OutpostNet. It uses only the installed Go toolchain. Offline
tests check bidirectional bytes, a buffered SSH banner, and visible failure
when CONNECT is rejected.
