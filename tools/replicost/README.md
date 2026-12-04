# Continuous-write replication lab (NET-PERF-1)

Four separate local processes run real MemoryStores, `GossipEngine.Run` and
loopback token-authenticated HTTP. Node1 publishes 200,000 unique opaque entities
in 100-member batches while push2s/pull3s is active. Every process has
`GOMAXPROCS=1`; the HTTP client timeout stays 10s. There are no preseeded replicas,
mock syncers, VMs, Mesh services, fsyncs or changed product bounds.

```sh
go build -ldflags '-X main.buildRevision=<revision>' -o replicost ./tools/replicost
python3 tools/replicost/run.py --binary ./replicost --out <new-run-directory>
```

Keep runs sequential and the host otherwise idle. The driver adds 10ms between
publication calls, polls visible counts, and finally hashes all complete canonical
key/value/version/ChangeID records on every replica. It rejects unequal hashes,
incorrect counts, any push transport/HTTP error, and convergence taking more than
600s after the last publication. The measured convergence includes the final
complete traversals. `result.json` records publication and total wall time,
per-process user+system CPU, heap, request/error counts, and intermediate samples.
CPU profiles cover publication through final traversals. `/stop` cancels and
joins gossip before flushing the profile. Local `/publish` and control endpoints
are lab scaffolding, not a product API.

Build the **same main.go** against protocol-3.0 `00b2550` and protocol-4.0
`bf872ad` in detached worktrees, without changing either module or adding local
`replace` directives:

```sh
# In each revision's worktree; HARNESS names this version of main.go.
go build -ldflags '-X main.buildRevision=<revision>' -o <binary> "$HARNESS"
```

Protocol 3.0 lacks Net's atomic `PutBatch` API. The compatibility adapter invokes
100 ordinary real `Put` calls per publication; protocol 4.0 invokes real
`PutBatch`, including its manifest. Reflection selects that API only at the lab
publication boundary. Thus the baseline has the same entity values, count,
publication grouping/delay, replication settings and hardware, but **does not**
simulate Mesh v2's staged records or establish its atomicity. This is a Net
primitive comparison; full Mesh/Let and VM acceptance remains V2-RANGE-7.
Content hashes are compared within each run (fresh versions differ between runs).

Inspect each node's profile with `go tool pprof -top -cum <binary> <profile>`.
Raw profiles contain build paths; keep them outside Git. Retain sanitized text
summaries and result JSON as repository evidence. The command uses Unix rusage,
matching supported Linux/macOS systems. `--keys` permits small smoke runs;
acceptance requires the default 200,000 and the fixed four processes.
