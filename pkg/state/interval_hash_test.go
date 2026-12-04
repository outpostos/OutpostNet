package state

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"
)

func TestIntervalHashCollectedValueWithHigherRequesterHorizon(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1_000_000}
	remote, stale := newCollectedServerStore(t, clock, 0, 0)
	local := mustGCMemoryStore(t, "local", clock, testRetention)
	if _, err := local.Apply(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if _, err := local.Delete(ctx, "unrelated"); err != nil {
		t.Fatal(err)
	}
	clock.now += 2 * retentionMS()
	if _, err := local.CollectTombstones(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 128; i++ {
		e, err := local.Put(ctx, fmt.Sprintf("stable/%03d", i), []byte("same"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := remote.Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	engine, spy := newDigestSpyPair(t, local, remote, 768<<10)
	if err := engine.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	assertAbsent(t, local, stale.Key)
	if len(spy.requests) == 0 || spy.requests[0].RangeHash == "" {
		t.Fatal("did not exercise interval hash")
	}
	if !peerStatusFor(t, engine, "remote").LastPullTime.IsZero() {
		t.Fatal("410/resync counted as completed hash round")
	}
}

func TestIntervalHashFailureRestartsCoverage(t *testing.T) {
	ctx := context.Background()
	a, b := pagingStore(t, false, "a"), pagingStore(t, false, "b")
	for i := 0; i < 100; i++ {
		if _, err := a.Put(ctx, fmt.Sprintf("key/%03d", i), []byte("a")); err != nil {
			t.Fatal(err)
		}
	}
	g, spy := newDigestSpyPair(t, a, b, 768<<10)
	spy.failAt = 3
	if err := g.AntiEntropyOnce(ctx); err == nil {
		t.Fatal("expected interrupted descent")
	}
	if !peerStatusFor(t, g, "remote").LastPullTime.IsZero() {
		t.Fatal("partial hash coverage reported success")
	}
	spy.failAt = 0
	spy.requests = nil
	clearPeerBackoffForTest(g, "remote")
	if err := g.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(spy.requests) == 0 || *spy.requests[0].StartKey != "" || spy.requests[0].EndKey != "" || spy.requests[0].RangeHash == "" {
		t.Fatal("retry did not restart at full root")
	}
}

func TestIntervalHashValidatesBoundsAndEnvelope(t *testing.T) {
	ctx := context.Background()
	s := pagingStore(t, false, "remote")
	g, err := NewGossipEngine(GossipConfig{NodeID: "remote", Store: s, Syncer: noopSyncer{}})
	if err != nil {
		t.Fatal(err)
	}
	start := "b"
	hash := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	for _, req := range []PullRequest{
		{RangeHash: hash}, {StartKey: &start, EndKey: "a", RangeHash: hash},
		{StartKey: &start, RangeHash: "bad"}, {StartKey: &start, RangeHash: hash, AfterKey: "c"},
		{StartKey: &start, RangeHash: hash, SincePosition: 1}, {StartKey: &start, RangeHash: hash, MaxBytes: 1},
	} {
		req.PolicyID = s.Policy().ID()
		if _, err := g.HandlePullResponse(ctx, req); err == nil {
			t.Fatalf("accepted invalid hash probe %+v", req)
		}
	}
	// The time-reference guard still runs before equality can terminate a range.
	_, err = g.HandlePullResponse(ctx, PullRequest{PolicyID: s.Policy().ID(), StartKey: &start, RangeHash: hash, GCHorizon: &Timestamp{WallMS: time.Now().Add(24 * time.Hour).UnixMilli()}})
	var offset *ClockOffsetError
	if !errors.As(err, &offset) {
		t.Fatalf("future horizon bypassed hash guard: %v", err)
	}
}

func TestIntervalHashSkipsEqualReceivedState(t *testing.T) {
	ctx := context.Background()
	a, b := pagingStore(t, false, "a"), pagingStore(t, false, "b")
	for i := 0; i < 1000; i++ {
		e, err := a.Put(ctx, fmt.Sprintf("key/%04d", i), []byte("value"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	engine, spy := newDigestSpyPair(t, a, b, 768<<10)
	if err := engine.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	total := 0
	for i, req := range spy.requests {
		raw, _ := json.Marshal(req)
		response, _ := json.Marshal(spy.responses[i])
		total += len(raw) + len(response)
	}
	if total > 2000 {
		t.Fatalf("equal interval exchanged %d bytes, want <=2000", total)
	}
	if !peerStatusFor(t, engine, "remote").InboundCaughtUp {
		t.Fatal("complete coverage not recorded")
	}
	// A committed mutation after both caches are populated must be found by the
	// very next pull, with no push or other write to repair a stale commitment.
	if _, err := b.Put(ctx, "late/key", []byte("late")); err != nil {
		t.Fatal(err)
	}
	if err := engine.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got, found, _ := a.Get(ctx, "late/key"); !found || string(got.Value) != "late" {
		t.Fatal("cached hash hid a committed write")
	}
	if _, err := b.Delete(ctx, "late/key"); err != nil {
		t.Fatal(err)
	}
	if err := engine.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got, found, _ := a.Get(ctx, "late/key"); !found || !got.Deleted {
		t.Fatal("cached hash hid a committed tombstone")
	}
}

func TestIntervalHashEqualityConfirmsPreviouslyRefusedReceipt(t *testing.T) {
	ctx := context.Background()
	ca, cb := &fixedPhysicalClock{now: 1_000_000}, &fixedPhysicalClock{now: 1_000_000}
	a, b := mustGCMemoryStore(t, "a", ca, testRetention), mustGCMemoryStore(t, "b", cb, testRetention)
	for i := 0; i < 100; i++ {
		if _, err := a.Put(ctx, fmt.Sprintf("key/%03d", i), []byte("same")); err != nil {
			t.Fatal(err)
		}
	}
	ca.now += 10 * 60 * 1000
	if _, err := a.Delete(ctx, "future-delete"); err != nil {
		t.Fatal(err)
	}
	g, _ := newDigestSpyPair(t, a, b, 768<<10)
	if err := g.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if peerStatusFor(t, g, "remote").LowestRefusedPosition == 0 {
		t.Fatal("clock refusal did not pin GC")
	}
	cb.now = ca.now
	spy := &digestSpy{target: g}
	reverse, err := NewGossipEngine(GossipConfig{NodeID: "remote", Store: b, Syncer: spy, PeerProvider: NewStaticPeerProvider([]string{"source"})})
	if err != nil {
		t.Fatal(err)
	}
	if err := reverse.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	// One more round has equal received state and must confirm the receipt from
	// the equal interval snapshot without reopening the full-record leaf.
	spy.requests = nil
	spy.responses = nil
	if err := reverse.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(spy.responses) != 1 || spy.responses[0].RangeEqual == nil || !*spy.responses[0].RangeEqual {
		t.Fatal("did not finish with root equality")
	}
	if peerStatusFor(t, g, "remote").LowestRefusedPosition != 0 {
		t.Fatal("equal receipt left GC pinned")
	}
}

func TestIntervalHashIncludesHiddenMembersAndManifest(t *testing.T) {
	ctx := context.Background()
	a, b := pagingStore(t, false, "a"), pagingStore(t, false, "b")
	for i := 0; i < 100; i++ {
		e, _ := a.Put(ctx, fmt.Sprintf("key/%04d", i), []byte("value"))
		if _, err := b.Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	batch, err := a.(BatchStore).PutBatch(ctx, []BatchMutation{{Key: "batch/a", Value: []byte("a")}, {Key: "batch/b", Value: []byte("b")}})
	if err != nil {
		t.Fatal(err)
	}
	// Both payloads have arrived, but the manifest has not. Published reads
	// cannot describe the receipt that anti-entropy must reconcile.
	for _, e := range batchWire(t, batch) {
		if _, err := b.Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if _, found, _ := b.Get(ctx, "batch/a"); found {
		t.Fatal("missing manifest published members")
	}
	engine, spy := newDigestSpyPair(t, b, a, 768<<10)
	if err := engine.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	var manifest bool
	for _, resp := range spy.responses {
		for _, e := range resp.Entries {
			manifest = manifest || e.Manifest != nil
		}
	}
	if !manifest {
		t.Fatal("internal manifest tombstone was omitted from differing ranges")
	}
	for _, key := range []string{"batch/a", "batch/b"} {
		if _, found, _ := b.Get(ctx, key); !found {
			t.Fatalf("batch remains hidden at %s", key)
		}
	}
	// Same received state must now finish with a single small probe, including
	// that internal tombstone, with no repeated payload or manifest transfer.
	spy.requests, spy.responses = nil, nil
	if err := engine.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(spy.responses) != 1 || spy.responses[0].RangeEqual == nil || !*spy.responses[0].RangeEqual {
		t.Fatal("received state did not hash equally")
	}
}

func TestIntervalHashConvergenceProperties(t *testing.T) {
	for _, durable := range []bool{false, true} {
		for seed := int64(0); seed < 24; seed++ {
			t.Run(fmt.Sprintf("durable=%v/seed=%d", durable, seed), func(t *testing.T) {
				data := make([]byte, 64)
				_, _ = rand.New(rand.NewSource(seed)).Read(data)
				exerciseIntervalConvergence(t, data, durable)
			})
		}
	}
}

func FuzzIntervalHashConvergence(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9})
	f.Add([]byte{255, 2, 128, 3, 0, 64, 2, 4, 3, 1})
	f.Fuzz(func(t *testing.T, data []byte) { exerciseIntervalConvergence(t, data, false) })
}

func exerciseIntervalConvergence(t *testing.T, data []byte, durable bool) {
	t.Helper()
	if len(data) > 64 {
		data = data[:64]
	}
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1_000_000}
	type gcBatchStore interface {
		BatchStore
		CollectTombstones(context.Context) (TombstoneGCResult, error)
	}
	stores := make([]gcBatchStore, 2)
	for i := range stores {
		id := fmt.Sprintf("node%d", i)
		if durable {
			s, err := NewDurableStore(DurableStoreConfig{NodeID: id, Dir: t.TempDir(), PhysicalClock: clock, TombstoneRetention: time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			stores[i] = s
		} else {
			s, err := NewMemoryStore(MemoryStoreConfig{NodeID: id, PhysicalClock: clock, TombstoneRetention: time.Millisecond, ArchiveDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			stores[i] = s
		}
	}
	// Shared keys ensure all generated histories exercise hash descent, while
	// divergence includes missing ranges, stale values, deletes and manifests.
	for i := 0; i < 96; i++ {
		e, err := stores[0].Put(ctx, fmt.Sprintf("stable/%03d", i), []byte("stable"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stores[1].Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	// Start with a legitimate shared GC horizon. Thereafter collection must use
	// configured peer acknowledgement, including while a partition hides batches.
	tomb, err := stores[0].Delete(ctx, "collected/common")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stores[1].Apply(ctx, tomb); err != nil {
		t.Fatal(err)
	}
	clock.now += 10
	for _, store := range stores {
		if _, err = store.CollectTombstones(ctx); err != nil {
			t.Fatal(err)
		}
	}
	engines := make([]*GossipEngine, 2)
	for i := range engines {
		engines[i], _ = newDigestSpyPair(t, stores[i], stores[1-i], 768<<10)
	}
	for i, v := range data {
		clock.now += 10
		s := stores[int(v)%2]
		key := fmt.Sprintf("changed/%02d", int(v)%13)
		switch (int(v) / 2) % 5 {
		case 0:
			if _, err := s.Put(ctx, key, []byte{v, byte(i)}); err != nil {
				t.Fatal(err)
			}
		case 1:
			if _, err := s.Delete(ctx, key); err != nil {
				t.Fatal(err)
			}
		case 2:
			batch, err := s.PutBatch(ctx, []BatchMutation{{Key: key, Value: []byte{v}}, {Key: fmt.Sprintf("batch/%02d", i), Deleted: v&8 != 0, Value: []byte{byte(i)}}})
			if err != nil {
				t.Fatal(err)
			}
			// Partial, duplicate, out-of-order payload receipt, missing manifest.
			for j, e := range batchWire(t, batch) {
				if (int(v)+j)%3 != 0 {
					if _, err := stores[1-int(v)%2].Apply(ctx, e); err != nil {
						t.Fatal(err)
					}
				}
			}
		case 3:
			if _, err := engines[int(v)%2].CollectTombstones(ctx); err != nil {
				t.Fatal(err)
			}
		case 4:
			e, err := s.Put(ctx, "stable/"+fmt.Sprintf("%03d", int(v)%96), []byte{v})
			if err != nil {
				t.Fatal(err)
			}
			if v&16 != 0 {
				if _, err := stores[1-int(v)%2].Apply(ctx, e); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for round := 0; round < 8; round++ {
		for _, g := range engines {
			if err := g.AntiEntropyOnce(ctx); err != nil {
				t.Fatal(err)
			}
			if err := g.SyncOnce(ctx); err != nil {
				t.Fatal(err)
			}
		}
		clock.now += 10
		for _, g := range engines {
			if _, err := g.CollectTombstones(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if durable && round == 3 {
			for _, s := range stores {
				if _, err := s.(*DurableStore).Compact(ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	var contents [2][]Entry
	var hashes [2][32]byte
	for i, s := range stores {
		entries, err := s.ListEntries(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// Canonicalize the public position-ordered read; positions are node-local.
		sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
		raw, err := json.Marshal(entries)
		if err != nil {
			t.Fatal(err)
		}
		contents[i] = entries
		hashes[i] = sha256.Sum256(raw)
	}
	if !bytes.Equal(hashes[0][:], hashes[1][:]) {
		for i := range contents[0] {
			if i >= len(contents[1]) {
				break
			}
			a, _ := json.Marshal(contents[0][i])
			b, _ := json.Marshal(contents[1][i])
			if !bytes.Equal(a, b) {
				t.Logf("first difference %s <> %s", a, b)
				break
			}
		}
		t.Logf("lengths %d %d", len(contents[0]), len(contents[1]))
		t.Fatalf("published content hashes diverge: %x != %x, history %x", hashes[0], hashes[1], data)
	}
	left, err := stores[0].(ReplicationReadStore).DigestRange(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	right, err := stores[1].(ReplicationReadStore).DigestRange(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	l, _ := json.Marshal(left)
	r, _ := json.Marshal(right)
	if !bytes.Equal(l, r) {
		t.Fatalf("received state (including tombstones/manifests) diverges, history %x", data)
	}
}
