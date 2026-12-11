# CI runners

Ordinary PR/push jobs use `${{ fromJSON(vars.CI_RUNS_ON || '"ubuntu-latest"') }}`.
Qualification, benchmark and stress jobs use `${{ fromJSON(vars.QUAL_RUNS_ON || '"ubuntu-latest"') }}`.
Both repository variables contain the JSON string `"self-hosted"`. This selects
the Linux Actions Runner Controller (ARC) scale set named `self-hosted`, shared
by the entire outpostos organization. Each job logs its ephemeral runner pod
name in its first step and in the job summary. Release workflows stay on
`ubuntu-latest`.

## Capacity and cancellation

ARC has minRunners 1 and maxRunners 2: **at most two concurrent jobs org-wide**.
Matrices use `max-parallel: 1`; workflow concurrency groups cancel superseded
runs for the same PR or branch and event. Separate repositories can still run
at the same time. Go commands limit compilation parallelism and use
`GOMAXPROCS=2`. There is no Mac runner or Mac host lock.

## Linux gates and tools

The Ubuntu 24.04 runner is privileged and uses Docker in Docker. All Linux
gates run, including real kernel tests and Docker builds where the repository
has those gates. Missing capability failures must be reported with the gate
name and concrete reason as **SKIPPED**, never as passing evidence.

The image supplies build-essential, make, pkg-config, iptables, iproute2,
chrony, Python pip/venv, zstd and rsync. Jobs prefer these tools. ARC job
network access uses HTTP(S) proxy `http://10.126.126.51:7890`; hosted fallback
jobs do not receive this proxy. Any necessary apt operation uses that proxy
and checks passwordless sudo before falling back to root execution.
`setup-go`, `setup-node` and `setup-python` restore dependency caches as
applicable. Go build/module caches are job-local and restored by setup-go;
`/cache` is available on ARC but is not required for hosted fallback. Private
module credentials and Git/SSH configuration stay in job temporary storage
and are removed by always-run cleanup. Short Unix socket paths point into
runner temporary storage and are cleaned up after each job.

## Return to hosted runners

Once GitHub-hosted billing is restored, unset both variables in Settings →
Secrets and variables → Actions → Variables, or run:

```sh
gh variable delete CI_RUNS_ON -R outpostos/OutpostNet
gh variable delete QUAL_RUNS_ON -R outpostos/OutpostNet
```

The expressions then fall back to `ubuntu-latest`. To restore ARC routing, set
both variables to the JSON string `"self-hosted"` (including the double quotes).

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

Private Git SSH connections use HTTP CONNECT through the ARC proxy to
`ssh.github.com:443`, with the existing pinned GitHub host keys and deploy
keys. The small Go transport helper uses only the installed toolchain; no
additional apt/apk package is needed. Without a proxy, hosted jobs keep direct
SSH. Offline tests check bidirectional bytes, a buffered SSH banner, and
visible failure when CONNECT is rejected. This avoids the observed direct
port-22 disconnect during large Range fetches.
