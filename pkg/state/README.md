# OutpostNet state primitives

`pkg/state` provides generic state replication primitives. Entries carry opaque
bytes and tombstones, not Let PodBinding, Mesh Entity/Task, Kubernetes, or
tunnel-specific types.

Public consumer surface:

- `Store` is the common seam implemented by `MemoryStore` and `DurableStore`.
- `Put`, `Delete`, `Get`, `ListEntries`, and `Observe` for local state.
- `CompareAndSet` for atomic conditional mutation by `EntryIdentity`.
- `Store.ImportLocal` / `BatchStore.ImportLocalBatch` for one-time local
  migrations preserving original HLCs under fresh local identities, with normal
  admission and merge rules ([NET-23 semantics and evidence](../../docs/local-import-net23.md)).
- `LocalStatus` reports local recovery readiness, current local position and
  committed resync purge counts/latest archive path (`Resync`). See
  [resync loss archives and early warning](../../docs/resync-loss.md).
- `CheckConsumerPosition` distinguishes resumable positions from positions that
  require a snapshot or resync. It is local-position scoped; it is not a global
  "all peers synced" claim.
- `GossipEngine.SyncOnce`, `AntiEntropyOnce`, and `Run` for peer exchange.
- `HTTPSyncer` and `NewHTTPHandler` for authenticated JSON/HTTP transport.
- `GossipEngine.ReplicationStatus` for a read-only, concurrency-safe view of
  local readiness and per-peer exchange results (see below).

Concurrency (NET-12):

- On one `GossipEngine`, `SyncOnce` and `AntiEntropyOnce` may run concurrently
  with each other, inbound handlers and `ReplicationStatus`. Each round method
  is non-reentrant: serialize calls to the same method. Custom stores, syncers,
  peer providers and policy/clock callbacks must support concurrent use.
- `Run` owns the push timer and one pull loop. On each push tick it starts
  concurrent rounds for idle peers outside backoff. A peer with an unfinished
  push skips that tick; other peers keep their configured cadence. There is at
  most one outstanding push round per peer, including all pages and resync.
  There is no write-triggered push or queued retry when a busy peer finishes:
  it waits for a later tick. Do not overlap `Run` with manual rounds or another
  `Run`. Maintenance follows pull rounds; cancellation joins all exchanges,
  so transports must honor their context.
- Manual `SyncOnce` fans out to peers and joins every started push before
  returning their errors. A local page/refusal-read failure cancels and joins
  its concurrent pushes. Repeated manual calls retain this caller-level
  barrier; use `Run` for independent periodic peer scheduling. Pull peer order
  is unchanged. See [NET-HOL-1 diagnosis and regression](../../docs/state-peer-push-net-hol-1.md).
- Push owns the outbound cursor; digest rounds always start fresh. Backoff is
  shared: a completed success clears it, while a later failure sets it again.
  Error history survives successes. A pull that started before a concurrent
  failure cannot claim inbound catch-up, even when it finishes afterwards.
  Refusal sets and push progress remain one atomic GC/vouching checkpoint.
- See [concurrency acceptance evidence](../../docs/state-concurrency-net12.md)
  for HTTP race tests, forced 410 resync, clock/refusal recovery and limitations.
  See the protocol 4.0 batch/interval-hash upgrade requirement below.

Identity model:

- `ChangeID` identifies the original write and is preserved when forwarded.
- `StateVersion` orders conflicting states through HLC plus writer identity.
- `Entry.Position` is a local consumption cursor and is not serialized on the wire.

Push paging and write limits (NET-7):

- `GossipConfig.MaxPushBytes` defaults to 768 KiB of encoded JSON request,
  including its envelope. Push walks local positions in order, acknowledging
  and saving progress after each page. `MaxPushPagesPerRound` defaults to 16
  per peer; remaining pages wait for that peer's next round.
  A transport or progress-save failure resumes from the last saved position.
  A transient rejection stops at the confirmed prefix; `clock_offset` refusals
  are skipped and tracked separately for GC/vouching (ADR-0006 D3/D4). A 410 or a
  `beyond_gc_horizon` rejection still triggers snapshot resync.
- A capped round only reports `OutboundRoundCaughtUp` when acknowledgements
  cover the position read at its start (or there is nothing left to replicate).
  Writes arriving during the round do not extend that target.
- Both `MemoryStoreConfig.MaxEntryBytes` and `DurableStoreConfig.MaxEntryBytes`
  default to 512 KiB. This bounds the **complete JSON encoding of an Entry**:
  base64 value, escaped key, writer/change identity and version metadata count;
  the node-local position does not. `Put` and successful-condition
  `CompareAndSet` reject larger entries with `errors.Is(err, ErrEntryTooLarge)`
  before persistence, visibility or notification. Tombstone mutations use the
  same limit. Zero selects the default; negative limits are invalid.
- `Apply` and durable recovery retain larger existing/remote entries for
  compatibility. Each such entry is sent alone, even if it exceeds
  `MaxPushBytes`. A warning and the per-peer `OversizedPushEntries` counter
  report each attempted send (including retries); the counter resets with the
  engine. If a legacy entry also exceeds the peer's HTTP request limit, that
  page fails visibly and cannot advance until the operator raises the limit.
- Construction requires `MaxPushBytes >= MaxEntryBytes + envelope overhead`
  (including the largest GC horizon encoding) and strictly less than the HTTP
  request limit. `HTTPSyncerConfig.MaxRequestBytes` declares that peer limit
  (default 1 MiB); `NewGossipEngine` checks it, and `NewHTTPHandler` checks its
  own `MaxRequestBytes` against the engine. Configure the sender for the
  smallest peer limit; limits are not negotiated on the wire. Other Syncers
  can expose `MaxRequestBytes() int64`, otherwise the 1 MiB default is assumed.
- Both stores implement the optional `BytePageStore.ChangesSinceBytes` seam.
  It seeks a maintained position index and copies only page payloads;
  page reads do not sort or materialize the remaining tail. Existing custom
  `Store` implementations remain compatible and are read one entry at a time.
  Wrappers should forward `BytePageStore` and `MaxEntryBytes() int64` when they
  change the store's default limit. Byte budgets count encoded entries plus
  commas, excluding the array; a first oversized entry is returned alone.

Digest anti-entropy (NET-8 / V2-NET-21, ADR-0004 D2):

- `GossipConfig.MaxDigestBytes` defaults to 768 KiB of **complete encoded
  request**, including the range, digest, horizon and continuation envelope.
  It must be positive and strictly below both the syncer's declared peer
  request limit and the local handler's limit. Zero selects the default.
- V2-NET-21 first sends a SHA-256 commitment to the complete received keyspace.
  Equal intervals finish immediately; differing intervals split at the requester's
  median key until at most 32 requester keys remain. Those leaves use the complete
  byte-paged digest below. Budgets below 2 KiB use complete records directly.
  Tombstones, hidden batch members and internal manifest records all participate.
  `range_hash` requests require an explicit `range_equal` response; malformed or
  missing replies fail visibly. No hash adopts a horizon or completes a batch.
- Each peer receives fresh coverage of the complete received keyspace every
  round, with leaves sorted into contiguous `[start_key, end_key)` intervals. `start_key` is explicitly
  present (a Go `*string`); the first is the empty string. Empty `end_key`
  means no upper bound. An empty requester sends one unbounded digest interval,
  which still runs the GC handshake; it is never mistaken for a snapshot.
- Every leaf interval includes all local keys in its bounds, including tombstones.
  Responders check only those bounds for collected values (410) and diff,
  returning keys the requester lacks as well as newer entries. The GC check
  repeats over the entire interval on each continuation, including keys before
  the diff cursor. Sampling, truncation and spreading coverage across rounds
  are forbidden; the proof is in [tombstone GC](../../docs/state-tombstone-gc.md).
- Diff pages are sorted by key, capped at 256 entries by default and at
  `PullRequest.MaxBytes` (default 1 MiB). `HTTPSyncer.PullSnapshot` caps that
  budget at `MaxResponseBytes`, including JSON escaping, the `more` /
  `next_key` envelope and the HTTP newline. The requester repeats the complete
  interval digest with exclusive `after_key = next_key` until `more` is false,
  then advances to the next digest interval. `HTTPSyncer.Pull` drains digest
  continuations for callers using its entries-only convenience API.
- A failed transfer, invalid continuation, apply error or 410/resync abandons
  the round; the next attempt starts from the first interval with a fresh
  digest. Already applied pages are ordinary merges; `LastPullTime` advances
  only after every interval finishes. Clock-ahead entries are per-entry
  refusals and do not fail the round or back off their forwarding peer.
  Resync alone never counts as a pull.
- A single digest record/envelope that cannot fit fails explicitly with
  `DigestEntryTooLargeError`; a diff entry that cannot fit fails with
  `PullEntryTooLargeError`. No oversized request is sent. A remote continuation
  key larger than the reserved local key budget can also cause an explicit
  digest size failure; raise the digest and peer limits in that case.
- Custom Syncers used for anti-entropy must implement `SnapshotSyncer` to return
  paging metadata for both digest and snapshot pulls. Missing support fails
  visibly. The built-in stores use the optional `ReplicationReadStore` described below.
  Custom stores without it retain the compatible `ListEntries` fallback.

Replication memory and ordered reads (NET-11):

- Both stores implement optional `ReplicationReadStore`: `DigestRange` returns
  owned metadata in key order within `[start, end)` (empty end is unbounded),
  `HasKey` checks presence without copying a value, and `DigestDiffPage` selects
  differences with the store policy and copies only values fitting the encoded
  response. Existing `Store` implementations remain source-compatible. Wrappers
  should forward this interface to keep the optimization.
- Key and position B-tree indexes contain only key/position references. Every
  committed Put, CAS, Apply, resync batch, recovery and purge updates both indexes
  under the entry lock; failed persistence never publishes index changes.
  Updating an entry costs O(log key count); each push page seeks in O(log key
  count) and visits only the page candidates it encodes.
- Anti-entropy uses an immutable received-metadata/hash snapshot per peer, then
  descends only differing intervals. Built-in stores cache it by committed
  received-state revision, reusing metadata for unchanged identities. Every
  committed set/remove invalidates it; restart rebuilds it. The cache uses
  O(key metadata) memory and adds no durable records. Hashing/copying a revised
  snapshot still takes O(key count) local work; this optimizes wire traffic. It never copies stored values to
  build a digest. Responders snapshot shallow immutable references only inside
  the requested interval; policy comparison and encoding run after unlocking,
  and only transmitted values are copied. No per-page full-store sorting occurs.
  Policy callbacks must treat entries as immutable, as for merge comparison.
  Returned metadata (including raw JSON) and response values belong to callers.
- Per-round allocation is O(key metadata + encoded digest requests + transmitted
  differences), rather than O(retained value bytes times digest/diff pages).
  Metadata snapshots are still O(key count), and a full-space diff may scan all
  keys; this change does not promise constant-memory digests or Merkle trees.
  Large policy metadata and actual differing payloads still cost their encoded
  size. Custom stores using the fallback retain their previous memory costs.
- `TestReplicationMemoryCeiling` exercises two replicas with 7,500 x 28 KiB values
  plus 200,000 small keys, two peer exchanges per round and push pages. With a
  soft Go memory limit it asserts sampled peak `HeapInuse` <= 2.5 times the
  combined retained value bytes (1,076,200,000 bytes) and allocation <= 1.5 GiB
  per round. Benchmarks compare 28/56 KiB values and 1k–200k push tails; see
  [NET-11 measurements](../../docs/replication-memory-net11.md) for commands,
  before/after results and measurement limits.

**Protocol upgrade:** V2-NET-19 raises `StateProtocolVersion` to **4.0**
(batch manifests). V2-NET-1b previously raised it to 3.0
(handshake time samples); NET-8 previously raised 1.0 to 2.0. See
[time reference](../../docs/time-reference.md) for host wiring and trust limits.
New/old majors reject each other (HTTP 426 for requests; response validation
also rejects an old peer). Mixed clusters are unsupported. Stop all hosts
embedding `pkg/state`, upgrade their pinned Net dependency and restart the
whole keyspace together (including Mesh, Let and Range test consumers where
applicable). Durable log format is unchanged. Consumer dependency upgrades and
three-VM RANGE-2 acceptance are separate tickets.

Durable store:

- `NewDurableStore(DurableStoreConfig{Dir, NodeID, ...})` opens a file-backed
  store with the same `Store` interface as `MemoryStore`.
- The directory contains a manifest, an append-only `state.log`, and a lock file.
  The manifest pins format version, node identity, and policy ID. Opening with a
  different node or policy fails. Concurrent opens of the same directory fail
  with `ErrDurableStoreLocked`.
- Local writes and accepted remote applies are appended to `state.log` and the
  log file is synced before the entry becomes visible or observers are notified.
  A failed append/sync returns an error; the failed entry is not readable and is
  not announced. Local counters may have gaps after failures, but committed
  counters are not reused.
- Concurrent remote `Apply` calls waiting behind a commit share durability in
  groups of at most 64 requests, with no intentional collection delay. Independent
  keys with compatible batch references use one existing batch log record and
  one fsync. Every accepting caller waits for that sync, publication and its
  notifications. Repeated keys, manifest records and the in-process full-manifest
  adapter retain ordered per-entry applies so validation sees prior receipts.
  Local writes, peer-progress saves and resync keep their existing behavior.
  See [NET-117 attribution and regression evidence](../../docs/durable-apply-net117.md).
- A failed or short append is rolled back: the log is truncated to its pre-append
  offset and best-effort synced, so the file keeps no byte the store did not
  confirm and a later cold start still opens the directory. The discarded durable
  sequence number is reused, which is safe because its bytes are gone — recovery
  derives the next sequence from the records that are actually on disk, so no
  sequence can collide in the log. Change counters are never reused.
- If that rollback itself fails, the store becomes fail-closed: it keeps serving
  already confirmed reads, but every `Put`, `Delete`, `CompareAndSet`, `Apply`,
  and `SavePeerProgress` returns `ErrDurableStoreUnwritable` and no further byte
  is written. A restart re-runs recovery, which repairs the torn tail.
- Recovery restores values, tombstones, HLC state, committed change counters, and
  local positions into a fresh store instance. A backward or frozen physical
  clock after restart advances from the recovered HLC instead of reusing an old
  `ChangeID` or regressing `StateVersion`.
- Recovery distinguishes an unconfirmed tail from confirmed corruption. A record
  is written by a single `Write` that ends in `\n`, so an unterminated final line
  (even one that happens to parse) was never confirmed: recovery truncates it,
  emits one warning, and opens the directory. Corrupt JSON or a regressed
  sequence in a *terminated* record is confirmed corruption and refuses the
  directory, as do corrupt manifests and unsupported format versions. A tail that
  cannot be truncated is also refused, with `ErrDurableLogTruncated`. The store
  never silently clears the directory or falls back to memory.
- `LocalStatus().Ready` is true while the replica serves local reads and false
  after `Close`, and `CheckConsumerPosition` then reports `NeedsSnapshot` instead
  of resuming. `Ready` stays a local-readiness signal; it never claims that peers
  were caught up. Recovery runs to completion before a store constructor returns,
  so a store that could not recover is not published at all.
- `DurableStore` also persists gossip peer push progress. `GossipEngine` advances
  that progress only after a peer acknowledges the push and the local progress
  record is durably saved. If progress saving fails, the sync returns an error
  and recovery can safely replay the unconfirmed entries.

Tombstone GC and compaction (opt-in, see `docs/state-tombstone-gc.md`):

- `TombstoneRetention` (both stores, default 0 = off) enables tombstone
  collection. Local stores call `CollectTombstones`; stores attached to a
  `GossipEngine` must collect through `GossipEngine.CollectTombstones`, which
  additionally waits until every current peer acknowledged the tombstone. Its
  `PeerProvider` must return the configured membership, not the live peers; an
  empty peer list is refused with `ErrTombstoneGCNoPeers`.
- Collected keys raise the store's GC horizon. `Apply`, snapshot resync
  included, refuses an absent key at or below the horizon. A peer whose digest
  still holds a value collected here, or whose horizon is lower and that this
  node cannot vouch for (it did not acknowledge every tombstone removed here,
  is below a horizon adopted from another peer, or has horizon zero while this
  node removed something), is refused with
  `ResyncRequiredError` (HTTP 410) and resyncs from a snapshot. A lower horizon
  alone, as during staggered collection in a healthy cluster, is not refused.
  Resync commits each snapshot page as one durable record (one fsync per page).
  A consumer position below the GC floor reports `NeedsSnapshot`.
- `DurableStore.Compact` rewrites the log as a snapshot through a synced temp
  file, rename and directory sync; `CompactionMinRecords` (default 0 = off)
  enables `CompactIfNeeded`. A directory sync failure after rename makes the
  store fail-closed.

Replication status (`GossipEngine.ReplicationStatus`):

- `GossipConfig.Clock` supplies emitted timestamps (default `time.Now`); hosts
  using a shared reference set `Clock: reference.Now`. The callback must be safe
  for concurrent use. Round starts, success/error times and the displayed retry
  deadline follow that reference; scheduling, backoff, RTT and catch-up event
  ordering retain local monotonic time. See [time reference](../../docs/time-reference.md#replication-status-timestamps-net-14)
  for clock-step and retry-deadline semantics.
- One `PeerReplicationStatus` per peer the `PeerProvider` currently returns:
  `AcknowledgedPosition` (persisted `PeerProgressStore` value when available),
  `OutboundCaughtUp` (`AcknowledgedPosition >= Local.CurrentPosition`, with the
  local position read first so the claim can only be conservative),
  `OutboundRoundCaughtUp` and `OutboundRoundTime` (see below),
  `LastPullTime` (start of the latest fully applied pull), `InboundCaughtUp`
  (a pull was applied and no exchange failed after it started), `CaughtUp`,
  `LastSuccessTime`, `LastError`/`LastErrorTime`/`LastErrorOperation` (kept
  after recovery), `ConsecutiveFailures` and `NextAttemptTime` (backoff).
- `OutboundCaughtUp` is an instantaneous "nothing left to push" fact. The
  local position also grows with every applied peer entry (Lamport merge), and
  the acknowledged position only moves on this node's push rounds, so under
  sustained writes anywhere in the connected set it is structurally false on a
  healthy cluster. `OutboundRoundCaughtUp` judges push rounds instead: each
  round reads the local position before collecting its changes and is caught
  up when the peer acknowledged every change up to that position. A round with
  nothing past the acknowledged position counts too (the peer holds everything
  this store can push, even when a resync purge left the local position on a
  floor no entry carries). It holds when `OutboundCaughtUp` holds, or when the
  latest push round was caught up and no exchange with the peer failed after
  that round started; a round skipped by backoff is not a round.
  `OutboundRoundTime` is the start of the latest caught-up round, kept after
  later failures: its age shows how fresh the claim is and, while the flag is
  false, since when the peer has been behind. Neither field gates tombstone GC
  (that uses the non-refused acknowledgement prefix), and `CaughtUp` remains
  `OutboundCaughtUp && InboundCaughtUp`.
- Reading the push-round fact: with no local writes a partitioned peer has
  nothing to be pushed, so `OutboundCaughtUp` and therefore
  `OutboundRoundCaughtUp` stay true; the flag only turns false for a
  partitioned peer once there are local changes it has not acknowledged.
  Reachability is `InboundCaughtUp` and `LastError`/`LastErrorTime`, not this
  flag. Under sustained writes anywhere in the connected set `CaughtUp` is
  structurally false for the same reason as `OutboundCaughtUp`; to establish
  "every peer holds this node's writes", stop local writes and wait for
  `OutboundRoundCaughtUp` with an `OutboundRoundTime` after that point on
  every peer.
- A round that skips a peer in backoff is not a pull. A snapshot resync clears
  backoff but does not move `LastPullTime`; the next pull does.
- These are local facts of this process: times are not persisted, so a fresh
  process reports no pull yet (`InboundCaughtUp=false`) while the persisted
  acknowledged position survives. Same semantics as OutpostMesh
  `GetReplicationStatus` (ticket 06); hosts map it to their own reporting
  (for example OutpostRange `ReplicationProgress`) instead of wrapping the
  Syncer to re-derive it. Mapped today by OutpostLet (`outpostlet.metadata`)
  and OutpostMesh (`outpostmesh.entities`), including the push-round fields
  as Range `outbound_round_caught_up` / `outbound_round_time`; see
  `docs/observation.md` section 4. OutpostNet's own processes do not run a
  `GossipEngine` and report no replication status.
- Credentials never appear: every pkg/state log line (debug through error) and
  every error returned by `SyncOnce`, `AntiEntropyOnce`, `ReplicationStatus` or
  `HTTPSyncer` names a peer by its address with the password masked
  (`user:password@host` and `scheme://user:password@host` alike). Per-peer
  errors from any `Syncer` have the password removed even if the Syncer quotes
  the raw address (the original error stays reachable through `errors.As`), and
  `HTTPSyncer` replaces its bearer token and the URL password with `[REDACTED]`
  even if a peer echoes them in an error body. The helpers live in
  `redact.go`.

Policies:

- `MergePolicy` is the single source for Store merge ordering and Gossip digest
  comparison. `NewGossipEngine` rejects an explicitly configured policy whose
  `ID()` differs from the store policy.
- Push and pull requests and responses carry that stable policy ID. Peers that
  omit it or use a different policy are rejected before state is applied.
- Digest metadata is `map[string]json.RawMessage`, so domain adapters can add
  summaries without adding Let- or Mesh-specific fields to the Net wire type.

HTTP adapter:

- `AuthMode` selects `token` (default), `token+cert` (both required), or `cert`.
  Certificate modes require HTTPS mutual TLS and bind request/response node IDs
  to group certificates. All modes retain `X-Outpost-Node-ID` consistency checks.
  See [HTTP node authentication](../../docs/http-node-auth.md) for host setup,
  migration, fail-closed configuration and visible counters.
- Request body size is bounded by `MaxRequestBytes` (default 1 MiB).
- Client response body size is bounded by `MaxResponseBytes` (default 1 MiB) for
  both success and error responses; oversized responses fail instead of being
  decoded as truncated JSON.
- `protocol_version` is the object `{"major":M,"minor":N}`; a body that does
  not decode (for example a bare integer) is a 400, and a major-version
  mismatch returns HTTP 426.

Boundaries:

- `DurableStore` is a state-replica durability mechanism, not a permanent event
  history or audit log. Incremental reads use current latest state by local
  position; callers that cannot validate a position must take a snapshot/resync.
- Each committed durable record is written and `fsync`ed before visibility. The
  manifest uses a temp file, rename, file sync, and best-effort directory sync.
  This distinguishes process-crash recovery from stronger storage-controller or
  full power-loss guarantees; the package does not claim protection beyond what
  the filesystem honors for synced file data and directory metadata.
- A rollback can only remove bytes the filesystem lets it truncate, and recovery
  can only repair a tail the filesystem reports. Failure modes that leave a
  truncated record *inside* confirmed history, or that lose already synced data,
  are outside what this store can detect; epoch and lineage guards for a
  directory that was deleted or replaced underneath the node are tracked
  separately.
- `CompareAndSet` and `Apply` append while holding the store's entry lock, so a
  slow `fsync` can delay concurrent readers of that store; `Put` and `Delete`
  append outside it. This lock scope is a known bound, not a correctness claim;
  ticket 03b evaluated it and left it unchanged (still open). `Compact` holds the
  commit lock and the log lock for the whole rewrite, so writers wait for it,
  while readers are blocked only while the entry map is copied.
- It does not import or adapt OutpostLet legacy wire formats. OutpostLet's
  `/metadata/v1` (protocol v3) adapter lives in OutpostLet
  (`pkg/services/metadata/legacy_wire.go`, ticket 04) together with its removal
  condition; this package only speaks `/state/v1`.

Clock refusal safety (V2-NET-1a, ADR-0006 D3/D4):

- All three incoming paths (push, digest, resync snapshot) count and skip entries
  beyond the five-minute HLC safety valve. Snapshot keys are held before apply;
  accepted entries still commit as one atomic batch. Within-valve ahead entries
  remain eligible and are marked. No forwarding peer backoff is charged for an
  entry refusal. Missing/newer keys are reoffered by every anti-entropy round.
- Push cursors pass clock refusals. Per-peer refused-position sets persist with
  durable progress and survive compaction. GC and vouching use the prefix before
  the earliest unresolved refusal; accepting that write or a replacement releases
  it. `ReplicationStatus.Peers` reports the raw `AcknowledgedPosition`,
  `RefusedPositions`, `LowestRefusedPosition` and safe `GCConfirmedPosition`.
  Outstanding refusals suppress outbound caught-up/round caught-up claims.
- Every incoming peer GC horizon is guarded against the same physical reference
  as HLC admission, including requests, responses, 410s and all snapshot pages;
  a future horizon is never used to purge or raise HLC. Collection also excludes
  tombstones beyond that reference plus the safety valve.
- `ReplicationStatus.Clocks`, store/engine `ClockStatus()` and warnings expose
  `clock_suspect`: per-writer refusal/ahead counts and per-peer horizon refusal
  counts. They are process-local observations, reset on recreation. Hosts map
  these facts into their observation stream; this change adds no Range dependency.
- V2-NET-1b adds time quality, bounded handshake samples, a shared host reference,
  and conservative retention, raising the state protocol to **3.0**. See
  [time reference configuration and acceptance](../../docs/time-reference.md).
  V2-NET-1c adds local HLC alarms, runtime step protection, a one-time horizon
  upgrade check and the offline `outpostnet-state-reset` command. See
  [clock recovery and acceptance evidence](../../docs/clock-reset.md) and
  [GC compatibility](../../docs/state-tombstone-gc.md#adr-0006-d3d4-clock-refusal-compatibility-v2-net-1a).


Batch commits (V2-NET-19, ADR-0011):

- Both stores implement `BatchStore`: call `PutBatch(ctx, []BatchMutation{...})`
  for a nonempty set of distinct keys, with optional tombstone members. It is an
  unconditional single-writer commit, with per-key HLC LWW and no ordering
  between batches. All local members validate/persist together before visibility.
- A replica hides incomplete received members from `Get`, `ListEntries` and
  `ChangesSince`, retaining prior visible values. Every member must arrive at its
  own version or be superseded by a newer received LWW version (D2); replacing
  batches join the transitive publication closure. B1 cannot publish beside a
  pre-B1 value while a received replacing batch is pending. Completion
  publishes synchronously before the accepting operation returns, with no timer
  or follow-up request. Consumption limits cannot split the joint publication.
- `ObserveChanges(func(Change))` delivers one notification per completed batch;
  `Change.Batch` identifies it and `Entries` contains its surviving changes.
  Ordinary writes have a nil batch. Legacy `Observe(func(Entry))` remains a
  per-entry adapter. Callbacks may read but must not reenter writes.
- `MaxBatchBytes` on both configs defaults to 16 MiB and bounds total encoded
  members plus one internal manifest record. `MaxEntryBytes` applies to each
  member and the manifest record. A batch may cross any number of replication
  pages; invalid, duplicate,
  empty or oversized batches fail before persistence/publication. Manifest bytes
  are O(N): one record plus fixed-size references. A 1,000-member batch of 1 KiB
  entities uses about 1.95 MB on the wire, including about 411 KB of batch metadata.
  The internal `\0outpost/batch/` namespace is reserved. Manifest records stay
  hidden from consumer reads/notifications and are GC-pinned while referenced
  or pending; missing records keep members hidden until receipt or final resync.
- Replication reads (`ReplicationChangesSince`, `ChangesSinceBytes`, key digests
  and diff pages) include durable hidden receipts. They are for replication,
  not consumer visibility. Custom wrappers should forward these optional seams
  and `BatchStore`. Received and published positions have different purposes;
  resume consumer cursors with `ChangesSince` and `CheckConsumerPosition`.
- Compaction preserves pending receipts and the prior published view. D5 reset
  archives/counts hidden future members too, preserving healthy pending/published
  survivors according to their prior visibility. See the linked
  [D3 safety appendix](../../docs/batch-safety-net19.md) for the GC, snapshot and
  offline-purge argument and executable cases. Architect approval is required
  before merge; deployment and Mesh migration are separate tickets.


V2-NET-21 folds interval-hash fields into NET-19's unshipped **protocol 4.0**;
there is no new version bump. Upgrade every embedding consumer together. Mixing
older 4.0 implementations without interval support is unsupported and fails on
missing equality responses. The [GC proof](../../docs/state-tombstone-gc.md) and
[batch composition](../../docs/batch-safety-net19.md) require architect review
before NET-21 merges. [Measured cost](../../docs/digest-cost-v2-net21.md).

## Agent peer transport

State and delivery may use the authenticated agent Unix socket instead of HTTP.
See [the peer transport guide](../../docs/peer-transport.md) for configuration, relay routing, host callbacks,
end-to-end acknowledgements, outage handling and transport matrix tests.

`PeerSyncerConfig.KeyClasses` fixes P1/P2 by longest key prefix (default P2).
Hosts declare their platform control areas and critical entity types as P1.
Mixed pages and batch manifests naming critical members are promoted together;
digests and snapshot pulls remain P2, and push acknowledgements are P1. See
[classification and egress budgets](../../docs/egress-scheduling.md#classification-at-host-construction).

Peer state transport uses configurable byte-progress expiry and an overall cap,
including progress forwarding across the local agent socket. It does not inherit
the HTTP client's 10-second timeout. See [peer exchange timeouts](../../docs/peer-transport.md#exchange-timeouts-net-115).
