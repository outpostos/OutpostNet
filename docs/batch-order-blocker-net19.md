# V2-NET-19: completion versus writer order

Status: resolved by the [architect ruling](https://github.com/outpostos/OutpostNet/issues/85#issuecomment-7410551707)
and amended ADR-0011: D1.3 is removed, D1.8 starts the bound at replica completion.
`TestBatchOrderCounterexample` now runs the real batch primitive through the
key-ordered pager: B2 publishes before B1, and incomplete B1 stays hidden.
The reproduction below records the original, superseded requirements; its
zero-valid-states result explains the amendment. The revised
[D3 appendix](batch-safety-net19.md) remains subject to architect review.


## Reproduction

```sh
go run ./docs/artifacts/v2-net19/order-counterexample
```

The program uses the current `MemoryStore` and real `DigestDiffPage`, with two
keys per page. Its ordinary writes stand in for the members of two hypothetical
batch commits; it does not claim the current store already has a batch API.
The writer commits B1 `{z/1,z/2}`, then disjoint B2 `{a/1,a/2}`. The key-ordered
digest diff returns all B2 members before any B1 members. Partition before the
next page. There are no replacements, tombstones, horizons, or clock refusals.

Observed output:

```text
writer commit order: B1={z/1,z/2}, B2={a/1,a/2}
first digest page: {a/1,a/2}; more=true
partition before next page: complete(B1)=false; complete(B2)=true
visible(B1)=false visible(B2)=false -> A1/D2: complete B2 remains invisible without further input
visible(B1)=false visible(B2)=true -> D1.3: B2 visible before B1
visible(B1)=true visible(B2)=false -> D1.2: B1 has no received members
visible(B1)=true visible(B2)=true -> D1.2: B1 has no received members
valid publication states under the literal requirements: 0
```

This demonstrates a permitted arrival pattern and enumerates the resulting
publication choices under the literal requirements. It is a spec consistency
example, not a failing test of an implemented batch feature.

## Requirements that need reconciliation

- [Architecture v0.2 §3 A1 and D9](https://github.com/outpostos/OutpostOS/blob/main/docs/architecture/OutpostOS-%E6%9E%B6%E6%9E%84%E6%96%B9%E6%A1%88-v0.2.md):
  a collected committed batch becomes visible without an external trigger;
  collected but invisible is not a legal stable state. D9 requires bounded
  visibility without further writes or requests.
- [ADR-0011 D2](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0011-batch-atomic-replication.md):
  completion is defined **if and only if** each member is present at its batch
  version or superseded by a newer version. B2 satisfies that definition.
- ADR-0011 D1.3: a later batch of the same writer cannot become visible before
  the previous batch. B1 has no received members and cannot be published.
- Issue #85 acceptance 1 explicitly includes arbitrary arrival, page splits,
  anti-entropy, A1 bounded visibility, and writer order. Restricting validation
  to push order would omit required paths.

The existing key-ordered diff is in `pkg/state/replication_read.go`:
`keyRange` traverses `byKey`; `digestDiffPage` emits candidates in that order.
ADR-0004 D2 requires contiguous key intervals, so changing those pages to writer
order would also require a design change. Holding B2 in a receive buffer until
B1 arrives still needs a precise ruling on what D2 means by "present" and
whether A1's bound starts at member receipt or predecessor readiness.

## Required architect decision

Clarify whether A1 is conditional on completion of the same writer's required
predecessors, and define the publication bound and observable waiting state for
that case. If so, explicitly reconcile the qualification with D2's completion
definition and the "collected but invisible" prohibition. Otherwise specify the
allowed publication behavior in this trace without assuming delivery of missing
members during a partition. The implementer has not selected either change to
the accepted architecture.

Per OutpostOS `AGENTS.md`, implementation stops on a conflict between ticket
requirements and code facts and reports evidence instead of changing an
architecture decision. Product code, protocol 3.0, and all VMs are unchanged;
V2-NET-20's worktree is independent.
