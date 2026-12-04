package state

import (
	"context"
	"fmt"
	"runtime"
	"testing"
)

// A one-key probe after a commit must not allocate a snapshot of unrelated keys.
func TestIntervalHashProbeAfterWriteBoundedAllocation(t *testing.T) {
	ctx := context.Background()
	s := pagingStore(t, false, "receiver")
	for i := 0; i < 10000; i++ {
		if _, err := s.Put(ctx, fmt.Sprintf("key/%08d", i), nil); err != nil {
			t.Fatal(err)
		}
	}
	g, err := NewGossipEngine(GossipConfig{NodeID: "receiver", Store: s, Syncer: noopSyncer{}})
	if err != nil {
		t.Fatal(err)
	}
	start := "key/00000000"
	req := PullRequest{PolicyID: s.Policy().ID(), StartKey: &start, EndKey: "key/00000001", RangeHash: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
	if _, err = g.HandlePullResponse(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Put(ctx, "unrelated", nil); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, err = g.HandlePullResponse(ctx, req); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	t.Logf("allocated bytes: %d", after.TotalAlloc-before.TotalAlloc)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 256<<10 {
		t.Fatalf("one-key probe after unrelated write allocated %d bytes; limit %d", allocated, 256<<10)
	}
}

// A wire member with a known manifest must not re-hash/validate all siblings.
func TestBatchMemberValidationBoundedAllocation(t *testing.T) {
	ctx := context.Background()
	source := pagingStore(t, false, "source").(*MemoryStore)
	target := pagingStore(t, false, "target").(*MemoryStore)
	mutations := make([]BatchMutation, 1000)
	for i := range mutations {
		mutations[i].Key = fmt.Sprintf("member/%04d", i)
	}
	entries, err := source.PutBatch(ctx, mutations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = target.Apply(ctx, manifestEntry(entries[0].Batch)); err != nil {
		t.Fatal(err)
	}
	ref := entries[0]
	ref.Batch = batchRef(ref.Batch)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < 100; i++ {
		if err = target.validateIncoming(ref); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&after)
	t.Logf("allocated bytes: %d", after.TotalAlloc-before.TotalAlloc)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 256<<10 {
		t.Fatalf("100 member validations allocated %d bytes; limit %d", allocated, 256<<10)
	}
}

func TestIntervalIndexSnapshotAndWireHash(t *testing.T) {
	ctx := context.Background()
	s := pagingStore(t, false, "source").(*MemoryStore)
	for i := 0; i < 200; i++ {
		if _, err := s.Put(ctx, fmt.Sprintf("key/%03d", i), nil); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := s.intervalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := s.DigestRange(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := newIntervalSnapshot(ctx, digest)
	if err != nil {
		t.Fatal(err)
	}
	// Later commits must neither mutate this view nor change the wire algorithm.
	if _, err = s.Put(ctx, "key/100", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Delete(ctx, "key/101"); err != nil {
		t.Fatal(err)
	}
	for _, start := range []string{"", "key/000", "key/099", "key/200"} {
		for _, end := range []string{"", "key/100", "key/199"} {
			if end != "" && end <= start {
				continue
			}
			actual, err := snapshot.hashRange(ctx, start, end, s.policy)
			if err != nil {
				t.Fatal(err)
			}
			expected, err := legacy.hashRange(ctx, start, end, s.policy)
			if err != nil {
				t.Fatal(err)
			}
			if actual != expected {
				t.Fatalf("snapshot/wire hash changed for [%q,%q)", start, end)
			}
		}
	}
}

func TestBatchValidationIndexesFollowReplacementAndRecovery(t *testing.T) {
	for _, durable := range []bool{false, true} {
		t.Run(fmt.Sprintf("durable=%v", durable), func(t *testing.T) {
			ctx := context.Background()
			source := pagingStore(t, false, "writer").(*MemoryStore)
			batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
			if err != nil {
				t.Fatal(err)
			}
			cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader"}
			var target Store
			if durable {
				s, err := NewDurableStore(cfg)
				if err != nil {
					t.Fatal(err)
				}
				target = s
			} else {
				target = pagingStore(t, false, "reader")
			}
			reopen := func() {
				if !durable {
					return
				}
				s := target.(*DurableStore)
				if _, err := s.Compact(ctx); err != nil {
					t.Fatal(err)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				var err error
				target, err = NewDurableStore(cfg)
				if err != nil {
					t.Fatal(err)
				}
			}
			defer func() {
				if durable {
					target.(*DurableStore).Close()
				}
			}()
			wire := batchWire(t, batch)
			foreign := wire[0]
			foreign.Key = "foreign"
			if _, err = target.Apply(ctx, foreign); err != nil {
				t.Fatal(err)
			}
			reopen()
			if _, err = target.Apply(ctx, manifestEntry(batch[0].Batch)); err == nil {
				t.Fatal("manifest ignored undeclared receipt after recovery")
			}
			if _, err = target.Put(ctx, "foreign", []byte("replacement")); err != nil {
				t.Fatal(err)
			}
			if _, err = target.Apply(ctx, manifestEntry(batch[0].Batch)); err != nil {
				t.Fatalf("overwritten reference still blocks manifest: %v", err)
			}
			reopen()
			invalid := wire[0]
			invalid.ChangeID = wire[1].ChangeID
			if _, err = target.Apply(ctx, invalid); err == nil {
				t.Fatal("member identity conflict admitted after recovery")
			}
			for _, e := range wire {
				if _, err = target.Apply(ctx, e); err != nil {
					t.Fatal(err)
				}
			}
			got, err := target.ListEntries(ctx)
			if err != nil || len(got) != 3 {
				t.Fatalf("completion after recovery: %d entries, %v", len(got), err)
			}
		})
	}
}
