package state_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/state"
)

type localImporter = state.BatchStore

func importTestStore(t *testing.T, durable bool, cfg state.MemoryStoreConfig) localImporter {
	t.Helper()
	var store state.Store
	var err error
	if durable {
		var disk *state.DurableStore
		disk, err = state.NewDurableStore(state.DurableStoreConfig{
			Dir: t.TempDir(), NodeID: cfg.NodeID, Policy: cfg.Policy,
			PhysicalClock: cfg.PhysicalClock, MaxEntryBytes: cfg.MaxEntryBytes,
			MaxBatchBytes: cfg.MaxBatchBytes, TombstoneRetention: cfg.TombstoneRetention,
		})
		if err == nil {
			t.Cleanup(func() { _ = disk.Close() })
		}
		store = disk
	} else {
		store, err = state.NewMemoryStore(cfg)
	}
	if err != nil {
		t.Fatal(err)
	}
	importer, ok := store.(localImporter)
	if !ok {
		t.Fatal("store has no supported local HLC-preserving import API")
	}
	return importer
}

func TestImportLocalConcurrentIdentityAllocation(t *testing.T) {
	ctx := context.Background()
	for _, durable := range []bool{false, true} {
		t.Run(fmt.Sprintf("durable=%v", durable), func(t *testing.T) {
			s := importTestStore(t, durable, state.MemoryStoreConfig{NodeID: "local"})
			entries := make(chan state.Entry, 24)
			var wg sync.WaitGroup
			for i := range 24 {
				wg.Go(func() {
					key := fmt.Sprintf("key/%d", i)
					var e state.Entry
					var err error
					if i%3 == 0 {
						e, err = s.Put(ctx, key, nil)
					} else {
						e, err = importOne(s, i%3 == 1, ctx, key, state.Mutation{}, state.Timestamp{WallMS: 1700000000000, Logical: uint16(i)})
					}
					if err != nil {
						t.Error(err)
						return
					}
					entries <- e
				})
			}
			wg.Wait()
			close(entries)
			seen := make(map[state.ChangeID]bool)
			for e := range entries {
				if e.ChangeID.OriginNodeID != "local" || e.ChangeID.Counter == 0 || seen[e.ChangeID] {
					t.Fatalf("nonlocal or reused identity: %+v", e.ChangeID)
				}
				seen[e.ChangeID] = true
			}
			if len(seen) != 24 {
				t.Fatalf("committed %d/24 writes", len(seen))
			}
		})
	}
}

type importPolicy struct{ state.MergePolicy }

var errImportDenied = errors.New("migration entry denied")

func (p importPolicy) ValidateApply(e state.Entry) error {
	if e.Key == "denied" {
		return errImportDenied
	}
	return p.MergePolicy.ValidateApply(e)
}

func importOne(s localImporter, batch bool, ctx context.Context, key string, m state.Mutation, ts state.Timestamp) (state.Entry, error) {
	if !batch {
		return s.ImportLocal(ctx, key, m, ts)
	}
	entries, err := s.ImportLocalBatch(ctx, []state.ImportMutation{{Key: key, Value: m.Value, Deleted: m.Deleted, HLC: ts}})
	if err != nil {
		return state.Entry{}, err
	}
	return entries[0], nil
}

func TestImportLocalAdmission(t *testing.T) {
	const now int64 = 1700000000000
	for _, durable := range []bool{false, true} {
		for _, batch := range []bool{false, true} {
			for _, tc := range []struct {
				name, key string
				ts        state.Timestamp
				value     string
				want      error
				cancelled bool
			}{
				{name: "policy", key: "denied", ts: state.Timestamp{WallMS: now}, want: errImportDenied},
				{name: "empty-key", ts: state.Timestamp{WallMS: now}},
				{name: "invalid-hlc", key: "invalid"},
				{name: "reserved-key", key: "\x00outpost/batch/fake", ts: state.Timestamp{WallMS: now}},
				{name: "entry-size", key: "oversized", ts: state.Timestamp{WallMS: now}, value: strings.Repeat("x", 2048), want: state.ErrEntryTooLarge},
				{name: "future-valve", key: "future", ts: state.Timestamp{WallMS: now + state.MaxClockOffsetMS + 1}},
				{name: "cancelled", key: "cancelled", ts: state.Timestamp{WallMS: now}, cancelled: true, want: context.Canceled},
			} {
				t.Run(fmt.Sprintf("durable=%v/batch=%v/%s", durable, batch, tc.name), func(t *testing.T) {
					s := importTestStore(t, durable, state.MemoryStoreConfig{NodeID: "local", PhysicalClock: state.PhysicalClockFunc(func() int64 { return now }), MaxEntryBytes: 1024, Policy: importPolicy{state.NewHLCLWWPolicy()}})
					notices := 0
					s.ObserveChanges(func(state.Change) { notices++ })
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					if tc.cancelled {
						cancel()
					}
					_, err := importOne(s, batch, ctx, tc.key, state.Mutation{Value: []byte(tc.value)}, tc.ts)
					if err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
						t.Fatalf("admission error = %v, want %v", err, tc.want)
					}
					if tc.name == "future-valve" {
						var offset *state.ClockOffsetError
						if !errors.As(err, &offset) {
							t.Fatalf("not a clock refusal: %v", err)
						}
					}
					view, err := s.ListEntries(context.Background())
					if err != nil || len(view) != 0 || notices != 0 {
						t.Fatalf("rejected import became visible: %+v notices=%d err=%v", view, notices, err)
					}
				})
			}
		}
	}
}

func TestImportLocalExistingNewerWinsAndClockNeverRegresses(t *testing.T) {
	ctx := context.Background()
	const now int64 = 1700000000000
	for _, durable := range []bool{false, true} {
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("durable=%v/batch=%v", durable, batch), func(t *testing.T) {
				s := importTestStore(t, durable, state.MemoryStoreConfig{NodeID: "local", PhysicalClock: state.PhysicalClockFunc(func() int64 { return now })})
				// A within-valve future import must raise the local clock, including logical overflow.
				ts := state.Timestamp{WallMS: now + 1000, Logical: 65535}
				imported, err := importOne(s, batch, ctx, "x", state.Mutation{Value: []byte("imported")}, ts)
				if err != nil {
					t.Fatal(err)
				}
				newer, err := s.Put(ctx, "x", []byte("newer"))
				if err != nil || newer.Version.HLC.Compare(ts) <= 0 || newer.ChangeID.Counter <= imported.ChangeID.Counter {
					t.Fatalf("later write regressed: %+v %v", newer, err)
				}
				for _, deleted := range []bool{true, false} {
					if _, err := importOne(s, batch, ctx, "x", state.Mutation{Value: []byte("stale"), Deleted: deleted}, state.Timestamp{WallMS: now - 1000, Logical: 8}); err != nil {
						t.Fatal(err)
					}
					got, _, err := s.Get(ctx, "x")
					if err != nil || got.Identity() != newer.Identity() {
						t.Fatalf("older import replaced newer version: %+v %v", got, err)
					}
				}
				after, err := s.Put(ctx, "after", nil)
				if err != nil || after.Version.HLC.Compare(newer.Version.HLC) <= 0 {
					t.Fatalf("old import lowered clock: %+v %v", after, err)
				}
			})
		}
	}
}

func TestImportLocalDurableRecovery(t *testing.T) {
	ctx := context.Background()
	for _, compact := range []bool{false, true} {
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("compact=%v/batch=%v", compact, batch), func(t *testing.T) {
				now := int64(1700000000000)
				cfg := state.DurableStoreConfig{Dir: t.TempDir(), NodeID: "local", PhysicalClock: state.PhysicalClockFunc(func() int64 { return now })}
				s, err := state.NewDurableStore(cfg)
				if err != nil {
					t.Fatal(err)
				}
				ts := state.Timestamp{WallMS: now + 1000, Logical: 42}
				e, err := importOne(s, batch, ctx, "x", state.Mutation{Value: []byte("expiry"), Deleted: true}, ts)
				if err != nil {
					t.Fatal(err)
				}
				// Also recover after out-of-order imports, one of which loses LWW.
				if _, err := importOne(s, batch, ctx, "x", state.Mutation{Value: []byte("stale")}, state.Timestamp{WallMS: now - 1000}); err != nil {
					t.Fatal(err)
				}
				if _, err := importOne(s, batch, ctx, "other", state.Mutation{}, state.Timestamp{WallMS: now - 2000}); err != nil {
					t.Fatal(err)
				}
				if compact {
					if _, err := s.Compact(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				now -= 10000
				s, err = state.NewDurableStore(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				got, ok, err := s.Get(ctx, "x")
				if err != nil || !ok || got.Identity() != e.Identity() {
					t.Fatalf("import changed on recovery: %+v %v", got, err)
				}
				next, err := s.Put(ctx, "x", []byte("after restart"))
				if err != nil || next.Version.HLC.Compare(ts) <= 0 || next.ChangeID.Counter <= e.ChangeID.Counter {
					t.Fatalf("recovery regressed: %+v %v", next, err)
				}
			})
		}
	}
}

func TestImportLocalGCHorizonAdmission(t *testing.T) {
	ctx := context.Background()
	for _, durable := range []bool{false, true} {
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("durable=%v/batch=%v", durable, batch), func(t *testing.T) {
				now := int64(1700000000000)
				s := importTestStore(t, durable, state.MemoryStoreConfig{NodeID: "local", PhysicalClock: state.PhysicalClockFunc(func() int64 { return now }), TombstoneRetention: time.Millisecond})
				deleted, err := s.Delete(ctx, "collected")
				if err != nil {
					t.Fatal(err)
				}
				now += 1000
				if _, err := s.(interface {
					CollectTombstones(context.Context) (state.TombstoneGCResult, error)
				}).CollectTombstones(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := importOne(s, batch, ctx, "collected", state.Mutation{Value: []byte("stale")}, deleted.Version.HLC); err == nil {
					t.Fatal("import resurrected a collected key")
				} else {
					var horizon *state.BeyondGCHorizonError
					if !errors.As(err, &horizon) {
						t.Fatal(err)
					}
				}
				if _, err := importOne(s, batch, ctx, "collected", state.Mutation{Deleted: true}, deleted.Version.HLC); err != nil {
					t.Fatal(err)
				}
				if _, ok, err := s.Get(ctx, "collected"); err != nil || ok {
					t.Fatalf("collected tombstone was restored: found=%v err=%v", ok, err)
				}
			})
		}
	}
}

func TestImportLocalDivergedReplicasConverge(t *testing.T) {
	ctx := context.Background()
	const base int64 = 1700000000000
	for _, durable := range []bool{false, true} {
		for _, batch := range []bool{false, true} {
			for _, order := range [][]int{{0, 1}, {1, 0}} {
				for _, path := range []string{"push", "anti-entropy"} {
					t.Run(fmt.Sprintf("durable=%v/batch=%v/order=%v/%s", durable, batch, order, path), func(t *testing.T) {
						now := base + 60000
						stores := make([]localImporter, 2)
						engines := make([]*state.GossipEngine, 2)
						peers := make([][]string, 2)
						urls := make([]string, 2)
						for i, id := range []string{"a", "b"} {
							stores[i] = importTestStore(t, durable, state.MemoryStoreConfig{NodeID: id, PhysicalClock: state.PhysicalClockFunc(func() int64 { return now })})
							wire, err := state.NewHTTPSyncer(state.HTTPSyncerConfig{NodeID: id, AuthToken: "import-test"})
							if err != nil {
								t.Fatal(err)
							}
							engines[i], err = state.NewGossipEngine(state.GossipConfig{NodeID: id, Store: stores[i], Syncer: wire, PeerProvider: state.PeerProviderFunc(func() []string { return peers[i] })})
							if err != nil {
								t.Fatal(err)
							}
							handler, err := state.NewHTTPHandler(state.HTTPHandlerConfig{NodeID: id, Engine: engines[i], AuthToken: "import-test"})
							if err != nil {
								t.Fatal(err)
							}
							server := httptest.NewServer(handler)
							t.Cleanup(server.Close)
							urls[i] = server.URL
						}
						for _, i := range order {
							ms := []state.ImportMutation{
								{Key: "X", Value: []byte("t2"), HLC: state.Timestamp{WallMS: base + 2000, Logical: 7}},
								{Key: "Y", Deleted: true, Value: []byte("expiry"), HLC: state.Timestamp{WallMS: base + 2000, Logical: 8}},
							}
							if i == 1 {
								ms = []state.ImportMutation{
									{Key: "X", Value: []byte("t1"), HLC: state.Timestamp{WallMS: base + 1000, Logical: 4}},
									{Key: "Y", Value: []byte("t0"), HLC: state.Timestamp{WallMS: base, Logical: 2}},
								}
							}
							if batch {
								if _, err := stores[i].ImportLocalBatch(ctx, ms); err != nil {
									t.Fatal(err)
								}
							} else {
								for _, m := range ms {
									if _, err := stores[i].ImportLocal(ctx, m.Key, state.Mutation{Value: m.Value, Deleted: m.Deleted}, m.HLC); err != nil {
										t.Fatal(err)
									}
								}
							}
							now += 60000 // The later migrating node must not gain a newer version.
						}
						peers[0], peers[1] = []string{urls[1]}, []string{urls[0]}
						for range 2 {
							for _, e := range engines {
								var err error
								if path == "push" {
									err = e.SyncOnce(ctx)
								} else {
									err = e.AntiEntropyOnce(ctx)
								}
								if err != nil {
									t.Fatal(err)
								}
							}
						}
						for _, s := range stores {
							x, ok, err := s.Get(ctx, "X")
							if err != nil || !ok || string(x.Value) != "t2" || x.Version != (state.StateVersion{WriterNodeID: "a", HLC: state.Timestamp{WallMS: base + 2000, Logical: 7}}) {
								t.Fatalf("stale X won: %+v %v", x, err)
							}
							y, ok, err := s.Get(ctx, "Y")
							if err != nil || !ok || !y.Deleted || string(y.Value) != "expiry" || y.Version.HLC != (state.Timestamp{WallMS: base + 2000, Logical: 8}) {
								t.Fatalf("Y resurrected: %+v %v", y, err)
							}
						}
					})
				}
			}
		}
	}
}

func TestImportLocalPreservesVersionAndAuthorsLocally(t *testing.T) {
	ctx := context.Background()
	for _, durable := range []bool{false, true} {
		name := "memory"
		if durable {
			name = "durable"
		}
		t.Run(name, func(t *testing.T) {
			s := importTestStore(t, durable, state.MemoryStoreConfig{
				NodeID: "local", PhysicalClock: state.PhysicalClockFunc(func() int64 { return 1700000060000 }),
			})
			original := state.Timestamp{WallMS: 1700000000000, Logical: 37}
			var previousCounter uint64
			for _, deleted := range []bool{false, true} {
				entry, err := s.ImportLocal(ctx, "entity", state.Mutation{Value: []byte("watermark"), Deleted: deleted}, original)
				if err != nil {
					t.Fatal(err)
				}
				if entry.Version != (state.StateVersion{WriterNodeID: "local", HLC: original}) || entry.ChangeID.OriginNodeID != "local" || entry.ChangeID.Counter <= previousCounter {
					t.Fatalf("import changed version/authorship: %+v", entry)
				}
				previousCounter = entry.ChangeID.Counter
				got, ok, err := s.Get(ctx, "entity")
				if err != nil || !ok || got.Identity() != entry.Identity() || got.Deleted != deleted || string(got.Value) != "watermark" {
					t.Fatalf("import not readable: %+v, found=%v err=%v", got, ok, err)
				}
				original.Logical++
			}
			last, _, _ := s.Get(ctx, "entity")
			next, err := s.Put(ctx, "entity", []byte("ordinary"))
			if err != nil || next.Version.HLC.Compare(last.Version.HLC) <= 0 || next.ChangeID.Counter <= last.ChangeID.Counter {
				t.Fatalf("later write did not advance: %+v, %v", next, err)
			}
		})
	}
}

func TestImportLocalBatchAdmissionIsAtomic(t *testing.T) {
	ctx := context.Background()
	ts := state.Timestamp{WallMS: 1700000000000, Logical: 9}
	for _, durable := range []bool{false, true} {
		for _, kind := range []string{"empty", "duplicate", "policy", "future", "batch-size"} {
			t.Run(fmt.Sprintf("durable=%v/%s", durable, kind), func(t *testing.T) {
				cfg := state.MemoryStoreConfig{NodeID: "local", PhysicalClock: state.PhysicalClockFunc(func() int64 { return ts.WallMS }), Policy: importPolicy{state.NewHLCLWWPolicy()}}
				ms := []state.ImportMutation{{Key: "ok", HLC: ts}, {Key: "other", HLC: ts}}
				switch kind {
				case "empty":
					ms = nil
				case "duplicate":
					ms[1].Key = "ok"
				case "policy":
					ms[1].Key = "denied"
				case "future":
					ms[1].HLC.WallMS += state.MaxClockOffsetMS + 1
				case "batch-size":
					cfg.MaxBatchBytes = 512
				}
				s := importTestStore(t, durable, cfg)
				notices := 0
				s.ObserveChanges(func(state.Change) { notices++ })
				_, err := s.ImportLocalBatch(ctx, ms)
				if err == nil {
					t.Fatal("invalid batch accepted")
				}
				if kind == "batch-size" && !errors.Is(err, state.ErrBatchTooLarge) {
					t.Fatal(err)
				}
				view, err := s.ListEntries(ctx)
				if err != nil || len(view) != 0 || notices != 0 {
					t.Fatalf("invalid batch partially committed: %+v notices=%d %v", view, notices, err)
				}
			})
		}
	}
}

func TestImportLocalBatchWaitsForPendingSupersedingBatch(t *testing.T) {
	ctx := context.Background()
	for _, durable := range []bool{false, true} {
		t.Run(fmt.Sprintf("durable=%v", durable), func(t *testing.T) {
			cfg := state.MemoryStoreConfig{NodeID: "source", PhysicalClock: state.PhysicalClockFunc(func() int64 { return 1700000000000 })}
			source := importTestStore(t, durable, cfg)
			replacing, err := source.PutBatch(ctx, []state.BatchMutation{{Key: "x", Value: []byte("newer")}, {Key: "z"}})
			if err != nil {
				t.Fatal(err)
			}
			cfg.NodeID = "target"
			target := importTestStore(t, durable, cfg)
			if _, err := target.Apply(ctx, replacing[0]); err != nil {
				t.Fatal(err)
			}
			if _, err := target.ImportLocalBatch(ctx, []state.ImportMutation{
				{Key: "x", Value: []byte("older"), HLC: state.Timestamp{WallMS: 1699999999000}},
				{Key: "y", Value: []byte("imported"), HLC: state.Timestamp{WallMS: 1699999999000, Logical: 1}},
			}); err != nil {
				t.Fatal(err)
			}
			if view, err := target.ListEntries(ctx); err != nil || len(view) != 0 {
				t.Fatalf("import published before its superseding batch: %+v %v", view, err)
			}
			if _, err := target.Apply(ctx, replacing[1]); err != nil {
				t.Fatal(err)
			}
			view, err := target.ListEntries(ctx)
			if err != nil || len(view) != 3 {
				t.Fatalf("complete batches did not publish: %+v %v", view, err)
			}
			x, _, _ := target.Get(ctx, "x")
			if string(x.Value) != "newer" {
				t.Fatalf("older imported member replaced newer receipt: %+v", x)
			}
		})
	}
}

func TestImportLocalBatchPreservesPerMemberHLCAndAtomicVisibility(t *testing.T) {
	ctx := context.Background()
	for _, durable := range []bool{false, true} {
		name := "memory"
		if durable {
			name = "durable"
		}
		t.Run(name, func(t *testing.T) {
			s := importTestStore(t, durable, state.MemoryStoreConfig{NodeID: "local", PhysicalClock: state.PhysicalClockFunc(func() int64 { return 1700000060000 })})
			batchStore, ok := s.(interface {
				ImportLocalBatch(context.Context, []state.ImportMutation) ([]state.Entry, error)
			})
			if !ok {
				t.Fatal("missing local batch import API")
			}
			var notices []state.Change
			s.(state.BatchStore).ObserveChanges(func(c state.Change) {
				view, err := s.ListEntries(ctx)
				if err != nil || len(view) != 2 {
					t.Errorf("partial imported batch: %+v %v", view, err)
				}
				notices = append(notices, c)
			})
			mutations := []state.ImportMutation{
				{Key: "x", Value: []byte("new"), HLC: state.Timestamp{WallMS: 1700000000002, Logical: 7}},
				{Key: "y", Value: []byte("expiry"), Deleted: true, HLC: state.Timestamp{WallMS: 1700000000001, Logical: 3}},
			}
			entries, err := batchStore.ImportLocalBatch(ctx, mutations)
			if err != nil {
				t.Fatal(err)
			}
			if len(notices) != 1 || notices[0].Batch == nil || len(notices[0].Entries) != 2 {
				t.Fatalf("not one complete notification: %+v", notices)
			}
			for i, e := range entries {
				if e.Version.HLC != mutations[i].HLC || e.Version.WriterNodeID != "local" || e.ChangeID.OriginNodeID != "local" || e.Batch == nil {
					t.Fatalf("batch import changed version/identity: %+v", e)
				}
			}
			// Reversed receipt must stay hidden until the whole imported batch arrives.
			target := importTestStore(t, durable, state.MemoryStoreConfig{NodeID: "target", PhysicalClock: state.PhysicalClockFunc(func() int64 { return 1700000060000 })})
			for i := len(entries) - 1; i >= 0; i-- {
				if _, err := target.Apply(ctx, entries[i]); err != nil {
					t.Fatal(err)
				}
				view, err := target.ListEntries(ctx)
				if err != nil || (i > 0 && len(view) != 0) || (i == 0 && len(view) != 2) {
					t.Fatalf("batch receipt visibility: %+v %v", view, err)
				}
			}
		})
	}
}
