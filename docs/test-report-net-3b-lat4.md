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
| Two fixed 2,000-count race stresses, normal and GOMAXPROCS=1 plus burner | Pending hosted workflow_dispatch. Local load 33.46 >= 4 CPUs; no local stress. |
| Then ten complete hosted agent jobs, all samples within unchanged bounds | Pending stress completion. |

Local focused peer and observation package race suites pass. Local full
HTTP/agent matrices, build/vet, format, classifier and agent build results and
hosted qualification will be recorded in the final evidence update. Linux
chrony/NTS executes on hosted runners. Local timing counts only if monitored
one-minute load stays below nproc throughout, per ruling 2.

Earlier failed and accepted LAT/LAT2/LAT3 evidence is preserved separately.
The original #107 VM/scale criteria remain outside this run; NET-107-AB may
append independent evidence. This PR stays non-draft and unmerged.
