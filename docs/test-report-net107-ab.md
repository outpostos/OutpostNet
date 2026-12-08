# NET-107-AB: VM scale comparison

**All nine trials at the pinned revisions pass. Current PR #108 VM qualification remains pending.** This evidence implements only the [2026-12-08 VM A/B architect comment](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7522578806). No product, dependency, referee or budget change is committed by this run.

Variant C was PR #108 head `83ebada` when the candidates were built. While the fixed campaign ran, LAT3/LAT4 changed `pkg/peer/egress.go` and `pkg/peer/peer.go`; the later head is `51333c0`. Those runtime files differ ([hash comparison](artifacts/net107-ab/head-divergence.json)). These results do **not** qualify the later head or its new ADR-0010 D8 eligibility definition. Under the ticket's scope stop, this run publishes the evidence and leaves a comparison using the later product code pending.

| Variant | Net revision | Result |
| --- | --- | --- |
| A | `e037769afa8936b82a2be9d27c81286a181cd3ae` | 3/3 pass |
| B | `9216095cf7c5ab2af5d9604b317efebe89518eaa` | 3/3 pass |
| C | `83ebada2dba802906f0cfddaf81a65fff060bc9c` | 3/3 pass; PR head at build time |

Each Net revision was built into Mesh main `a830b63be22efac0be357b565760e722fc3f1dd0` and Let `345793901e0a89a03772336937459373e98c2598` (the #148 fix), using temporary build-only replacements. The corresponding Net agent and Service binaries were also built and deployed. Linux Go was 1.26.2; Range source was `a1bfe63b97a2ee94c1bcde3a352d9146a099ff00`. Build/module information, binary hashes, staged-hash verification procedure and the final four-VM candidate hash audit are archived. No go.mod/go.sum change is part of this evidence commit.

Only outpost-node1–4 were used. Product `node0` is physical outpost-node2. The sequence was exactly A B C A B C A B C, with no scale retries. Each trial started from the original baseline Mesh store, restored inactive before subsequent trials; all four Mesh stores were reset together. Let metadata was preserved across trials, with its owners stopped during each binary switch. This is the requested scale-only experiment: the earlier 7,500-record/215 MB backlog stage and partition were not performed or seeded.

The original scale producer published 200,000 `urn:r:a:d…` entities in batches of 100 through the public API. The native referee retains 2s steady visibility, 5s catch-up ceiling and catch-up p99 ≤2s; complete-content convergence remains ≤600s after the last publication acknowledgement. Readback time includes traversing and hashing all four replicas. The scale configuration retains the default unpaced agent egress, explicit 8 MiB peer queue cap and default qdisc. Criterion-1 traffic and its 6 Mbit/s injection are outside this experiment.

| Trial | Variant | Four matching 200k hashes after publication (s) | Native replay / capture | Host load1 min–max |
| --- | --- | ---: | --- | --- |
| 1 | A | 238.583 | pass / complete | 26.52–52.77 |
| 2 | B | 320.404 | pass / complete | 29.15–55.66 |
| 3 | C | 298.703 | pass / complete | 33.88–57.50 |
| 4 | A | 296.128 | pass / complete | 37.32–54.59 |
| 5 | B | 296.112 | pass / complete | 37.38–56.30 |
| 6 | C | 299.799 | pass / complete | 36.43–79.91 |
| 7 | A | 306.982 | pass / complete | 39.52–63.49 |
| 8 | B | 316.225 | pass / complete | 35.18–79.68 |
| 9 | C | 289.254 | pass / complete | 34.96–50.29 |

[Trial records](artifacts/net107-ab/trials.json) retain counts, hashes, native status and telemetry summaries. Every sampled one-minute host load exceeds nproc=20. Maximum guest steal over the sampled intervals is 6.74%; no guest CPU reads are missing. Load1/5/15, raw guest `/proc/stat` and NVMe iostat were scheduled every 10s. Host scheduling produced a maximum observed sampler gap of 11.63s, retained explicitly. NVMe interval-average read/write await maxima are 50.92/204.22 ms. Iostat uses host PST; Unix timestamps and the archived timebase record provide UTC alignment.

**Attribution:** the original visibility failure did not reproduce on either bisect endpoint or the initial PR head. C meets the numerical ≥2/3 condition at 3/3, but there are no failing trials on which to establish the requested starvation overlap. High host load alone does not establish the historical failure's cause. There is no differential bad endpoint, so the conditional bisect was not triggered and no first bad commit is claimed. This result does not overturn the earlier seeded/restarted failures or reproduce their predecessor sequence. The later PR product code still needs VM evidence; #107 and full Range acceptance remain unqualified.

| Architect requirement | Status / evidence |
| --- | --- |
| Three Net variants embedded in fixed Mesh/Let | Pass for the fixed revisions above; later PR head pending |
| Three trials each, interleaved, fresh Mesh stores | Pass: nine recorded trials and reset/operator records |
| Host load, guest steal and NVMe every 10s | Recorded with zero missing guest reads and quantified scheduling jitter |
| Environmental verdict or conditional bisect | Historical cause unresolved; no differential failure; moved head untested |
| Original 4.0 baseline, 600/600 each | Pass before and after; [fresh probes](artifacts/net107-ab/restored-probes.json), [restoration audit](artifacts/net107-ab/restoration-audit.json), [Range-agent hashes](artifacts/net107-ab/range-agent-restoration.json) |
| Durable evidence | Nine native seals / 36 members verified; archive and retrieval index linked below |

The original restoration driver queried K3s after stopping Let and exited with an operator error after all nine trials. The retained successful recovery procedure reconciles disposable managed Pods while candidate APIs are live, pauses their Let owners, stops the cohort, then restores checked inactive backups. No live metadata directory was rewound. The cleanup helper retained its live-path/open-file guards and added only this run's three exact inactive store paths. All original binaries/configuration/units/certificates/NTS and Range-agent hashes match; six services are active per VM, metadata push2/pull5 and default qdisc are restored. Final VM free space is 44.902–48.223 GiB. Private backups, candidate stores/binaries and disposable build trees are removed after archive verification; cleanup is recorded in the evidence directory.

Local validation at C=`83ebada`: build, vet, exact CI formatting and agent build pass. Both complete Mac race matrices exit 1 and are retained as **invalid timing**, under ruling 2: HTTP load1 5.75–41.16 and agent 2.89–80.13 on four CPUs. HTTP reports small P1 1.287860s and incomplete large-page producers within its window; native share is 30.20%. Agent reports a 3.883s page timeout in `TestEgressBatchVisibilityAt200K`. No retry or timing qualification is claimed. The earlier all-tracked-files format listing includes archived v1-legacy files; the actual `make fmt && git diff --exit-code` passes with no source changes. Linux real chrony/NTS passes under race ([result](artifacts/net107-ab/linux-nts-result.json)). Original/sanitized log hashes and complete load/log records are archived. Later LAT4 CI evidence remains separate.

The [evidence index](artifacts/net107-ab/README.md) provides the verified HDD archive, replay commands and all native manifests/verdicts. Raw native bytes were neither edited nor resealed. This is an evidence-only addition to the existing non-draft PR #108; no merge or baseline promotion.
