package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"
)

func batchWire(t testing.TB, entries []Entry) []Entry {
	t.Helper()
	raw, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	var result []Entry
	if err = json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestBatchManifestCollectedRefCannotReplaceExistingKey(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock})
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: clock, TombstoneRetention: time.Minute})
	target.Put(ctx, "a", []byte("old"))
	clock.now++
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	clock.now++
	target.Delete(ctx, "gc")
	clock.now += 120000
	if _, err = target.CollectTombstones(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = target.Apply(ctx, batchWire(t, batch)[0]); !errors.As(err, new(*BeyondGCHorizonError)) {
		t.Fatalf("collected manifest ref admitted: %v", err)
	}
}

func TestBatchManifestMissingUntilReceiptAndRestart(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := source.ReplicationChangesSince(ctx, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var record Entry
	for _, e := range batchWire(t, raw) {
		if e.Manifest != nil {
			record = e
		}
	}
	cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader"}
	target, err := NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = target.applySnapshotPage(ctx, batchWire(t, batch)); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		got, _ := target.ListEntries(ctx)
		if len(got) != 0 {
			t.Fatalf("record missing but members published: %+v", got)
		}
	}
	check()
	if _, err = target.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	target.Close()
	target, err = NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	check()
	notices := 0
	target.ObserveChanges(func(c Change) {
		notices++
		got, _ := target.ListEntries(ctx)
		if len(got) != 2 || len(c.Entries) != 2 {
			t.Fatalf("record arrival split publication: %+v", got)
		}
	})
	if _, err = target.Apply(ctx, record); err != nil {
		t.Fatal(err)
	}
	if notices != 1 {
		t.Fatalf("record arrival stalled: %d", notices)
	}
}

func TestBatchManifestGCPinnedThenCollectedResync(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock, TombstoneRetention: time.Minute})
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: clock})
	if _, err = target.applySnapshotPage(ctx, batchWire(t, batch)); err != nil {
		t.Fatal(err)
	}
	clock.now += 120000
	gc, err := source.CollectTombstones(ctx)
	if err != nil || gc.Collected != 0 || gc.Blocked != 1 {
		t.Fatalf("live manifest collected: %+v %v", gc, err)
	}
	source.Put(ctx, "a", []byte("new"))
	source.Put(ctx, "b", []byte("new"))
	gc, err = source.CollectTombstones(ctx)
	if err != nil || gc.Collected != 1 {
		t.Fatalf("unused manifest leaked: %+v %v", gc, err)
	}
	page, err := source.ReplicationChangesSince(ctx, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	held := map[string]struct{}{}
	for _, e := range page {
		held[e.Key] = struct{}{}
	}
	if _, err = target.applySnapshotPage(ctx, batchWire(t, page)); err != nil {
		t.Fatal(err)
	}
	if _, err = target.finishResync(ctx, held, source.GCHorizon()); err != nil {
		t.Fatal(err)
	}
	got, _ := target.ListEntries(ctx)
	if len(got) != 2 {
		t.Fatalf("collected record resync stalled: %+v", got)
	}
	if len(target.pendingBatches) != 0 {
		t.Fatal("collected/not-received manifest left a phantom pending batch")
	}
}

func TestBatchManifestFinalHorizonRetiresMissingRecord(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock})
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: clock})
	if _, err = target.applySnapshotPage(ctx, batchWire(t, batch)); err != nil {
		t.Fatal(err)
	}
	if _, err = target.finishResync(ctx, map[string]struct{}{"a": {}, "b": {}}, Timestamp{WallMS: clock.now - 1}); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatal("lower horizon supplied unknown manifest")
	}
	if _, err = target.finishResync(ctx, nil, batch[0].Batch.RecordHLC); err != nil {
		t.Fatal(err)
	}
	if len(target.pendingBatches) != 0 {
		t.Fatal("final horizon failed to retire collected batch")
	}
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatal("retired batch became visible")
	}
}

func TestBatchManifestConflictsFailBeforePageCommit(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := source.ReplicationChangesSince(ctx, 0, 0)
	page := batchWire(t, raw)
	// A valid reference but a member identity inconsistent with the hashed list.
	for i := range page {
		if page[i].Key == "b" {
			page[i].Version.HLC.Logical++
		}
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	if _, err = target.applySnapshotPage(ctx, page); err == nil {
		t.Fatal("conflicting page admitted")
	}
	got, _ := target.ReplicationChangesSince(ctx, 0, 0)
	if len(got) != 0 {
		t.Fatal("invalid page partly committed")
	}
	ref := batchWire(t, batch)[0]
	ref.Key = "foreign"
	if _, err = target.Apply(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err = target.Apply(ctx, manifestEntry(batch[0].Batch)); err == nil {
		t.Fatal("manifest ignored inconsistent prior receipt")
	}
}

func FuzzBatchSupersessionClosure(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6}, uint8(1))
	f.Add([]byte{6, 5, 4, 3, 2, 1, 0}, uint8(3))
	f.Fuzz(func(t *testing.T, order []byte, width uint8) {
		if len(order) > 64 {
			order = order[:64]
		}
		ctx := context.Background()
		source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
		target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
		source.PutBatch(ctx, []BatchMutation{{Key: "a", Value: []byte("B1")}, {Key: "b"}})
		source.PutBatch(ctx, []BatchMutation{{Key: "b", Value: []byte("B3")}, {Key: "c"}})
		source.PutBatch(ctx, []BatchMutation{{Key: "c", Value: []byte("B5")}, {Key: "d", Value: []byte("B5")}})
		raw, _ := source.ReplicationChangesSince(ctx, 0, 0)
		wire := batchWire(t, raw)
		check := func() {
			t.Helper()
			got, _ := target.ListEntries(ctx)
			values := map[string]string{}
			for _, e := range got {
				values[e.Key] = string(e.Value)
			}
			if values["a"] == "B1" && (values["b"] != "B3" || values["c"] != "B5" || values["d"] != "B5") {
				t.Fatalf("partial transitive publication: %v", values)
			}
			if values["b"] == "B3" && (values["c"] != "B5" || values["d"] != "B5") {
				t.Fatalf("partial superseding publication: %v", values)
			}
		}
		notices := 0
		target.ObserveChanges(func(Change) { notices++; check() })
		order = append(append([]byte(nil), order...), 0, 1, 2, 3, 4, 5, 6)
		pageWidth := int(width%7) + 1
		for i := 0; i < len(order); {
			end := i + pageWidth
			if end > len(order) {
				end = len(order)
			}
			var page []Entry
			for _, j := range order[i:end] {
				page = append(page, wire[int(j)%len(wire)])
			}
			if _, err := target.applySnapshotPage(ctx, page); err != nil {
				t.Fatal(err)
			}
			check()
			i = end
		}
		got, _ := target.ListEntries(ctx)
		if len(got) != 4 || notices != 3 {
			t.Fatalf("all data delivered but stalled/renotified: visible=%d notices=%d", len(got), notices)
		}
	})
}

func TestBatchD2RepublishChurnAcrossRestart(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader"}
	target, err := NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { target.Close() }()
	for round := 0; round < 8; round++ {
		value := []byte(fmt.Sprint(round))
		for _, keys := range [][2]string{{"a", "b"}, {"b", "c"}, {"c", "d"}} {
			if _, err = source.PutBatch(ctx, []BatchMutation{{Key: keys[0], Value: value}, {Key: keys[1], Value: value}}); err != nil {
				t.Fatal(err)
			}
		}
		raw, _ := source.ReplicationChangesSince(ctx, 0, 0)
		page := batchWire(t, raw)
		rand.New(rand.NewSource(int64(round))).Shuffle(len(page), func(i, j int) { page[i], page[j] = page[j], page[i] })
		check := func() {
			t.Helper()
			got, _ := target.ListEntries(ctx)
			values := map[string]string{}
			for _, e := range got {
				values[e.Key] = string(e.Value)
			}
			if values["a"] == string(value) && (values["b"] != string(value) || values["c"] != string(value) || values["d"] != string(value)) {
				t.Fatalf("round %d partial closure: %v", round, values)
			}
		}
		unsubscribe := target.ObserveChanges(func(Change) { check() })
		for i, e := range page {
			if _, err = target.Apply(ctx, e); err != nil {
				t.Fatal(err)
			}
			check()
			if i == len(page)/2 {
				unsubscribe()
				if _, err = target.Compact(ctx); err != nil {
					t.Fatal(err)
				}
				target.Close()
				target, err = NewDurableStore(cfg)
				if err != nil {
					t.Fatal(err)
				}
				check()
				unsubscribe = target.ObserveChanges(func(Change) { check() })
			}
		}
		unsubscribe()
		got, _ := target.ListEntries(ctx)
		if len(got) != 4 {
			t.Fatalf("round %d stalled: %+v", round, got)
		}
		for _, e := range got {
			if string(e.Value) != string(value) {
				t.Fatalf("round %d complete-but-invisible: %+v", round, got)
			}
		}
	}
}

func TestBatchFullMemberClockRefusalReturnsError(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: PhysicalClockFunc(func() int64 { return 1000000 + MaxClockOffsetMS + 1 })})
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: PhysicalClockFunc(func() int64 { return 1000000 })})
	if _, err = target.Apply(ctx, batch[0]); !errors.As(err, new(*ClockOffsetError)) {
		t.Fatalf("clock refusal lost by full-manifest adapter: %v", err)
	}
}

func TestBatchD2HorizonClosureSharesConsumerPosition(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "z-writer", PhysicalClock: clock})
	b1, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	other, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "a-writer", PhysicalClock: clock})
	if _, err = other.Apply(ctx, b1[1]); err != nil {
		t.Fatal(err)
	}
	b3, err := other.PutBatch(ctx, []BatchMutation{{Key: "b"}, {Key: "c", Deleted: true}})
	if err != nil {
		t.Fatal(err)
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: clock})
	for _, e := range []Entry{b1[0], b3[0]} {
		if _, err = target.Apply(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	held := map[string]struct{}{}
	raw, _ := target.ReplicationChangesSince(ctx, 0, 0)
	for _, e := range raw {
		held[e.Key] = struct{}{}
	}
	cursor := target.CurrentPosition()
	if _, err = target.finishResync(ctx, held, b3[1].Version.HLC); err != nil {
		t.Fatal(err)
	}
	got, _ := target.ChangesSince(ctx, cursor, 1)
	if len(got) != 2 {
		t.Fatalf("horizon closure split at consumer position: %+v", got)
	}
}
