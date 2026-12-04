package state

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"testing"
	"time"
)

func TestBatchArrivalPublishesOnce(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	entries, err := source.PutBatch(ctx, []BatchMutation{{Key: "a", Value: []byte("one")}, {Key: "b", Value: []byte("two")}})
	if err != nil {
		t.Fatal(err)
	}
	var notices []Change
	target.ObserveChanges(func(c Change) { notices = append(notices, c) })
	if _, err := target.Apply(ctx, entries[1]); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatalf("half visible: %v", got)
	}
	start := time.Now()
	if _, err := target.Apply(ctx, entries[0]); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 2 {
		t.Fatalf("complete batch invisible: %v", got)
	}
	if time.Since(start) > time.Second {
		t.Fatal("A1 publication exceeded one second")
	}
	if len(notices) != 1 || len(notices[0].Entries) != 2 || notices[0].Batch == nil {
		t.Fatalf("notifications: %+v", notices)
	}
}

func TestBatchSnapshotAndCompactionKeepPriorVisibleValues(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a", Value: []byte("new")}, {Key: "b", Value: []byte("new")}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader"}
	target, err := NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	old := batch[0]
	old.Batch = nil
	old.Version.HLC.WallMS--
	old.Value = []byte("old")
	if _, err = target.Apply(ctx, old); err != nil {
		t.Fatal(err)
	}
	if _, err = target.applySnapshotPage(ctx, batch[:1]); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		e, ok, err := target.Get(ctx, "a")
		if err != nil || !ok || string(e.Value) != "old" {
			t.Fatalf("prior value hidden or replaced: %+v %v", e, err)
		}
	}
	check()
	if _, err = target.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	savedPosition := target.CurrentPosition()
	target.Close()
	target, err = NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if target.CurrentPosition() != savedPosition {
		t.Fatalf("compaction recovery advanced position: %d -> %d", savedPosition, target.CurrentPosition())
	}
	check()
	if _, err = target.applySnapshotPage(ctx, batch[1:]); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 2 || string(got[0].Value) != "new" {
		t.Fatalf("snapshot complete but invisible: %+v", got)
	}
}

func TestBatchOrderCounterexample(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	b1, err := source.PutBatch(ctx, []BatchMutation{{Key: "z/1"}, {Key: "z/2"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.PutBatch(ctx, []BatchMutation{{Key: "a/1"}, {Key: "a/2"}}); err != nil {
		t.Fatal(err)
	}
	startKey := ""
	page, err := source.DigestDiffPage(ctx, PullRequest{StartKey: &startKey, Limit: 4}, PullResponse{})
	if err != nil {
		t.Fatal(err)
	}
	if !page.More || len(page.Entries) != 4 || page.Entries[2].Key != "a/1" {
		t.Fatalf("counterexample page: %+v", page)
	}
	start := time.Now()
	for _, e := range page.Entries {
		if _, err = target.Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := target.ListEntries(ctx); len(got) != 2 {
		t.Fatalf("B2 not visible during partition: %+v", got)
	}
	if time.Since(start) > time.Second {
		t.Fatal("A1 exceeded one second")
	}
	if _, err = target.Apply(ctx, b1[0]); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := target.Get(ctx, "z/1"); ok {
		t.Fatal("B1 half visible")
	}
	// The partition delivers no further pages or external requests to settle B2.
}

func TestBatchD2SupersessionAndCompanion(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	b1, _ := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	other, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "other-writer"})
	if _, err := other.Apply(ctx, b1[1]); err != nil {
		t.Fatal(err)
	}
	b2, _ := other.PutBatch(ctx, []BatchMutation{{Key: "b", Value: []byte("replacement")}, {Key: "c"}})
	older := b1[1]
	older.Batch = nil
	older.Version.HLC.WallMS--
	target.Apply(ctx, older)
	target.Apply(ctx, b1[0])
	if _, ok, _ := target.Get(ctx, "a"); ok {
		t.Fatal("older version counted as replacement")
	}
	target.Apply(ctx, b2[0])
	if _, ok, _ := target.Get(ctx, "a"); ok {
		t.Fatal("B1 published beside pre-B1 b while replacement is pending")
	}
	if e, _, _ := target.Get(ctx, "b"); string(e.Value) == "replacement" {
		t.Fatal("replacement batch half visible")
	}
	target.Apply(ctx, b2[1])
	if got, _ := target.ListEntries(ctx); len(got) != 3 {
		t.Fatalf("replacement batch did not complete: %+v", got)
	}
}

func TestBatchArbitraryArrivalAndPageSplits(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}, {Key: "c", Deleted: true}, {Key: "d"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"push", "digest", "snapshot"} {
		for seed := int64(0); seed < 32; seed++ {
			t.Run(fmt.Sprintf("%s/%d", mode, seed), func(t *testing.T) {
				target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
				order := rand.New(rand.NewSource(seed)).Perm(len(batch))
				notices := 0
				target.ObserveChanges(func(Change) { notices++ })
				for i := 0; i < len(order); {
					end := i + 1 + int(seed%2)
					if end > len(order) {
						end = len(order)
					}
					var page []Entry
					for _, index := range order[i:end] {
						page = append(page, batch[index])
					}
					switch mode {
					case "push":
						g, _ := NewGossipEngine(GossipConfig{NodeID: "reader", Store: target, Syncer: &loopSyncer{}})
						_, err = g.HandlePush(ctx, PushRequest{ProtocolVersion: StateProtocolVersion, PolicyID: target.Policy().ID(), Entries: page})
					case "digest":
						g := &GossipEngine{store: target}
						err = g.applyDigestPage(ctx, "peer", page)
					case "snapshot":
						_, err = target.applySnapshotPage(ctx, page)
					}
					if err != nil {
						t.Fatal(err)
					}
					got, _ := target.ListEntries(ctx)
					if end < len(order) && len(got) != 0 {
						t.Fatalf("half visible at %d: %+v", end, got)
					}
					if end == len(order) && (len(got) != 4 || notices != 1) {
						t.Fatalf("complete: %d entries, %d notices", len(got), notices)
					}
					i = end
				}
			})
		}
	}
}

func TestBatchClockResetKeepsPendingSurvivorHidden(t *testing.T) {
	ctx := context.Background()
	base := int64(1800000000000)
	now := base
	// A physical-clock step between members is the D5 partial-purge case.
	calls := 0
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: PhysicalClockFunc(func() int64 {
		calls++
		if calls > 1 {
			return base + 3600000
		}
		return base
	})})
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}, {Key: "c"}})
	if err != nil {
		t.Fatal(err)
	}
	now = base + 3600000
	cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader", PhysicalClock: PhysicalClockFunc(func() int64 { return now })}
	target, err := NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range batch[:2] {
		if _, err = target.Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	before := target.CurrentPosition()
	target.Close()
	now = base
	result, err := ResetDurableClock(ctx, ClockResetConfig{Dir: cfg.Dir, Reference: cfg.PhysicalClock})
	if err != nil {
		t.Fatal(err)
	}
	if result.Purged != 2 || result.Archived != 2 || result.Floor <= before {
		t.Fatalf("reset counts/floor: %+v", result)
	}
	target, err = NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatalf("pending survivor visible: %+v", got)
	}
	if target.hlc.Current().WallMS > base+MaxClockOffsetMS {
		t.Fatal("future HLC restored from batch metadata")
	}
}

func TestBatchCompactionDoesNotInventConsumptionChanges(t *testing.T) {
	ctx := context.Background()
	cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "writer"}
	store, err := NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}}); err != nil {
		t.Fatal(err)
	}
	before := store.CurrentPosition()
	if _, err = store.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	store.Close()
	store, err = NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if store.CurrentPosition() != before {
		t.Fatalf("recovery invented changes: %d -> %d", before, store.CurrentPosition())
	}
}

func TestBatchD2VisibleReplacementCompletesMissingMember(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	batch, _ := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	other, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "other"})
	if _, err := other.Apply(ctx, batch[1]); err != nil {
		t.Fatal(err)
	}
	replacement, err := other.Put(ctx, "b", []byte("newer"))
	if err != nil {
		t.Fatal(err)
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	if _, err = target.Apply(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	if _, err = target.Apply(ctx, batch[0]); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 2 {
		t.Fatalf("visible supersession did not complete: %+v", got)
	}
}

func TestBatchD2MutualReplacementsPublishTogether(t *testing.T) {
	ctx := context.Background()
	base := int64(1000000)
	first, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "first", PhysicalClock: PhysicalClockFunc(func() int64 { return base })})
	b1, _ := first.PutBatch(ctx, []BatchMutation{{Key: "a", Value: []byte("first")}, {Key: "b"}})
	calls := 0
	second, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "second", PhysicalClock: PhysicalClockFunc(func() int64 {
		calls++
		if calls == 1 {
			return base - 1
		}
		return base + 1
	})})
	b2, _ := second.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b", Value: []byte("second")}})
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: PhysicalClockFunc(func() int64 { return base + 1 })})
	notices := 0
	target.ObserveChanges(func(Change) {
		notices++
		got, _ := target.ListEntries(ctx)
		if len(got) != 2 {
			t.Fatalf("dependency closure half visible: %+v", got)
		}
	})
	if _, err := target.Apply(ctx, b1[0]); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatal("first batch premature")
	}
	if _, err := target.Apply(ctx, b2[1]); err != nil {
		t.Fatal(err)
	}
	if notices != 2 {
		t.Fatalf("mutually replacing batches stalled or notified twice: %d", notices)
	}
	a, _, _ := target.Get(ctx, "a")
	b, _, _ := target.Get(ctx, "b")
	if string(a.Value) != "first" || string(b.Value) != "second" {
		t.Fatalf("wrong LWW values: %+v %+v", a, b)
	}
}

func TestBatchD2TransitiveRepublishClosure(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	for _, k := range []string{"a", "b", "c", "d"} {
		target.Put(ctx, k, []byte("old"))
	}
	b1, _ := source.PutBatch(ctx, []BatchMutation{{Key: "a", Value: []byte("B1")}, {Key: "b"}})
	b3, _ := source.PutBatch(ctx, []BatchMutation{{Key: "b", Value: []byte("B3")}, {Key: "c"}})
	b5, _ := source.PutBatch(ctx, []BatchMutation{{Key: "c", Value: []byte("B5")}, {Key: "d", Value: []byte("B5")}})
	notices := 0
	target.ObserveChanges(func(Change) {
		notices++
		got, _ := target.ListEntries(ctx)
		for _, e := range got {
			if string(e.Value) == "old" {
				t.Fatalf("notification saw partial closure: %+v", got)
			}
		}
	})
	for _, e := range []Entry{b5[0], b3[0], b1[0], b3[0], b5[0]} {
		if _, err := target.Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
		got, _ := target.ListEntries(ctx)
		for _, e := range got {
			if string(e.Value) != "old" {
				t.Fatalf("closure premature: %+v", got)
			}
		}
	}
	cursor := target.CurrentPosition()
	if _, err := target.Apply(ctx, b5[1]); err != nil {
		t.Fatal(err)
	}
	if notices != 3 {
		t.Fatalf("complete closure stalled or duplicate notices: %d", notices)
	}
	got, _ := target.ChangesSince(ctx, cursor, 1)
	if len(got) != 4 {
		t.Fatalf("consumer split joint publication: %+v", got)
	}
	for _, e := range []Entry{b1[1], b3[1], b5[1]} {
		if _, err := target.Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if notices != 3 {
		t.Fatalf("duplicate delivery renotified closure: %d", notices)
	}
}

func TestBatchThousandMembersLinearWireAndDisk(t *testing.T) {
	ctx := context.Background()
	cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "writer", PhysicalClock: PhysicalClockFunc(func() int64 { return 1800000000000 })}
	source, err := NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	mutations := make([]BatchMutation, 1000)
	for i := range mutations {
		mutations[i] = BatchMutation{Key: fmt.Sprintf("entity/%04d", i), Value: make([]byte, 1024)}
	}
	if _, err = source.PutBatch(ctx, mutations); err != nil {
		t.Fatal(err)
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: cfg.PhysicalClock})
	var wireBytes int
	var cursor uint64
	for {
		page, err := source.ChangesSinceBytes(ctx, cursor, 768<<10)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		encoded, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		wireBytes += len(encoded)
		var decoded []Entry
		if err = json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatal(err)
		}
		if _, err = target.applySnapshotPage(ctx, decoded); err != nil {
			t.Fatal(err)
		}
		cursor = page[len(page)-1].Position
	}
	if wireBytes > 3<<20 {
		t.Fatalf("linear batch wire exceeded 3 MiB: %d", wireBytes)
	}
	got, _ := target.ListEntries(ctx)
	if len(got) != 1000 {
		t.Fatalf("complete wire batch invisible: %d", len(got))
	}
	result, err := source.Compact(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.BytesAfter > 6<<20 {
		t.Fatalf("linear compacted log exceeded 6 MiB: %d", result.BytesAfter)
	}
	t.Logf("1000 x 1024-byte entities: wire=%d compacted=%d", wireBytes, result.BytesAfter)
}
