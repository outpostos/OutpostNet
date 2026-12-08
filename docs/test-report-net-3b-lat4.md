# NET-3B-LAT4 — eligible P1 backlog

Scope: only OutpostNet#107 architect ruling 4 and accepted ADR-0010 D8,
2026-12-08, on existing PR #108. No VM access or scale attribution.

P1's eligible-chunk snapshot now governs both native backlogged bytes and
share credit under the scheduler mutex. Submitted-but-ineligible time earns
neither. Existing pending-demand bounds and the LAT3 idle-reset fix retain
only debt earned during eligible periods. The forced idle regression retains
its empty-queue interleaving and 30% assertion; its prelude now earns debt by
preempting eligible P1 with P0, rather than using the superseded setup window.
The blocked-write meter test follows the same eligibility definition.

`EgressSample` reports cumulative union time and maximum episode duration per
peer for submitted-but-ineligible P1, including ongoing episodes. Range's
existing MetricSample events carry the two nanosecond metrics. No contract,
dependency, bandwidth, latency budget, chunk size or allowance changes.

| Ruling 4 criterion | Evidence/status |
| --- | --- |
| One locked eligibility predicate for accounting and credit; setup excluded | Setup regression red: 262,144 P3 bytes incorrectly counted. Green after fix; deterministic credit test also checks zero credit during P2/P3 setup progress. |
| Native cumulative/max ineligible time, logs and Range evidence | Updated real-message test checks ongoing dial-delay metrics; union/episode test and Range observation mapping test pass locally. Metrics also appear in full-agent sample logs. |
| Keep genuine eligible debt / idle-reset protection | Forced real-write empty-queue regression passes with eligible-period debt. |
| Two fixed 2,000-count race stresses, normal and GOMAXPROCS=1 plus burner | **Pass**, hosted [48115193830](https://github.com/outpostos/OutpostNet/actions/runs/48115193830): all three tests pass 2,000/2,000 in each mode, zero failures (12,000 executions). Minimum observed share 30.46875%. Local load 33.46 >= 4 CPUs; no local stress. |
| Then ten complete hosted agent jobs, all samples within unchanged bounds | **Pass**, fixed hosted [48126937486](https://github.com/outpostos/OutpostNet/actions/runs/48126937486), 10/10 full jobs green: all 4,866 samples within budget, worst P0 **429.221 ms**, small P1 **767.646 ms**, minimum native share **30.58310%**; every large-page producer completes. |

The [durable evidence index](artifacts/net-3b-lat4/README.md), [manifest](artifacts/net-3b-lat4/manifest.json) and [all-ten summary](artifacts/net-3b-lat4/qualification-summary.json) retain every attempt and sample, with original/sanitized hashes. Both manual batches use the exact product/test/workflow source `dbaf227`; no manual rerun, sample exclusion or budget waiver was used. Final evidence-only commits preserve the recorded source hashes. **Ruling 4 is qualified; the original VM/scale criteria remain separate and unqualified by this run.**

Local peer/observation race suites, all-package build/vet, format, agent build,
five classifier tests and actionlint pass. The complete local HTTP matrix has
one small-P1 timing failure (1.025087 s); its monitored one-minute load is
3.45–139.35 on four CPUs, so timing is invalid. The complete local agent matrix
has no failures; its load is 8.47–32.04, so its timing is also invalid. All 448
HTTP and 443 agent P0/P1 samples and complete logs are retained. No timing pass
is claimed from either local matrix, and no retry was made.

Ordinary hosted [CI 48115199558](https://github.com/outpostos/OutpostNet/actions/runs/48115199558)
passes both complete HTTP/agent jobs, including Linux real chrony/NTS.
Across their 975 P0/P1 samples: worst P0 380.834 ms, small P1 595.433 ms,
minimum native four-agent share 30.63973%. All large-page producers complete.
These ordinary jobs are separate from the required fixed stress/ten-job batch.

The idle-reset regression was also run in a detached diagnostic checkout with
only the old idle reset reintroduced: it fails at P1=77,824 / 524,288 (14.84%).
The retained red patch and log make this repeatable. Its green result is in the
complete focused package log. Initial intermediate fixture failures are retained:
a P0 admission downgrade prevented the new eligible-debt prelude from queuing
its expected class (corrected by using the existing admitted-write seam), and
the old blocked-write meter expectation still used the superseded definition.
Neither is omitted from the evidence.

Earlier failed and accepted LAT/LAT2/LAT3 evidence is preserved separately.
The original #107 VM/scale criteria remain outside this run; NET-107-AB may
append independent evidence. This PR stays non-draft and unmerged.
