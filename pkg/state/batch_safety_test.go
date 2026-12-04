package state

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBatchTombstoneCollectedBeforeOtherMemberArrives(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock, TombstoneRetention: time.Minute})
	batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "deleted", Deleted: true}, {Key: "live", Value: []byte("live")}})
	if err != nil {
		t.Fatal(err)
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: clock, TombstoneRetention: time.Minute})
	if _, err = target.Apply(ctx, batch[0]); err != nil {
		t.Fatal(err)
	}
	clock.now += 120000
	if gc, err := target.CollectTombstones(ctx); err != nil || gc.Collected != 1 {
		t.Fatalf("GC: %+v %v", gc, err)
	}
	if _, err = target.Apply(ctx, batch[1]); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 1 || got[0].Key != "live" {
		t.Fatalf("collected member blocked completion: %+v", got)
	}
	stale := batch[0]
	stale.Batch = nil
	stale.Deleted = false
	stale.Version.HLC.WallMS--
	if _, err = target.Apply(ctx, stale); err == nil {
		t.Fatal("collected value resurrected")
	}
}

func TestBatchCompletedResyncHorizonEvidence(t *testing.T) {
	for _, above := range []bool{false, true} {
		t.Run(fmt.Sprint(above), func(t *testing.T) {
			ctx := context.Background()
			clock := &fixedPhysicalClock{now: 1000000}
			source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock})
			batch, _ := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
			target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: clock})
			if _, err := target.applySnapshotPage(ctx, batch[:1]); err != nil {
				t.Fatal(err)
			}
			if got, _ := target.ListEntries(ctx); len(got) != 0 {
				t.Fatal("half visible before final horizon adoption")
			}
			horizon := batch[1].Version.HLC
			if above {
				horizon = Timestamp{WallMS: horizon.WallMS - 1}
			}
			if _, err := target.finishResync(ctx, map[string]struct{}{"a": {}}, horizon); err != nil {
				t.Fatal(err)
			}
			got, _ := target.ListEntries(ctx)
			if (!above && len(got) != 1) || (above && len(got) != 0) {
				t.Fatalf("horizon evidence: %+v", got)
			}
		})
	}
}

func TestBatchSnapshotClockRefusalIsNotCompletion(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock})
	batch, _ := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	// Retain a valid single-writer manifest across a clock jump between members.
	batch[1].Version.HLC.WallMS += 3600000
	for i := range batch {
		batch[i].Batch.Members[1].Version = batch[1].Version
		batch[i].Batch.RecordHLC = batch[1].Version.HLC
		batch[i].Batch.RecordHLC.Logical++
		batch[i].Batch.Hash = batchHash(batch[i].Batch.Members)
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: clock})
	got, err := target.applySnapshotPage(ctx, batch)
	if err != nil || got.Refused != 2 {
		t.Fatalf("page: %+v %v", got, err)
	}
	if _, err = target.finishResync(ctx, map[string]struct{}{"a": {}, "b": {}}, Timestamp{WallMS: clock.now}); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatal("held refused member completed batch")
	}
}

func TestBatchFailedFinalPurgeLeavesHorizonAndVisibility(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	fail := false
	target, err := NewDurableStore(DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader", PhysicalClock: clock, preAppendHook: func(r durableRecord) error {
		if fail && r.Type == durableRecordPurge {
			return errors.New("purge unavailable")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock})
	batch, _ := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	if _, err = target.applySnapshotPage(ctx, batch[:1]); err != nil {
		t.Fatal(err)
	}
	fail = true
	if _, err = target.finishResync(ctx, map[string]struct{}{"a": {}}, batch[1].Version.HLC); err == nil {
		t.Fatal("purge reported success")
	}
	if !target.GCHorizon().isZero() {
		t.Fatal("failed purge adopted horizon")
	}
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatal("failed purge published batch")
	}
	fail = false
	if _, err = target.finishResync(ctx, map[string]struct{}{"a": {}}, batch[1].Version.HLC); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 1 {
		t.Fatal("successful final horizon did not publish")
	}
}

func TestBatchDurableCommitFailureAndTornTail(t *testing.T) {
	ctx := context.Background()
	fail := true
	cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "writer", preAppendHook: func(r durableRecord) error {
		if fail && r.Type == durableRecordBatch {
			return errors.New("disk unavailable")
		}
		return nil
	}}
	target, err := NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	mutations := []BatchMutation{{Key: "a"}, {Key: "b"}}
	if _, err = target.PutBatch(ctx, mutations); err == nil {
		t.Fatal("failed batch reported success")
	}
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatal("failed batch visible")
	}
	fail = false
	batch, err := target.PutBatch(ctx, mutations)
	if err != nil {
		t.Fatal(err)
	}
	target.Close()
	// An unconfirmed next batch cannot make its first member visible on recovery.
	record, _ := json.Marshal(durableRecord{FormatVersion: durableFormatVersion, Sequence: 9999, Type: durableRecordBatch, Batch: []durableBatchEntry{{Entry: batch[0], Position: 9999}}})
	f, err := os.OpenFile(filepath.Join(cfg.Dir, durableLogFile), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(record[:len(record)/2])
	f.Close()
	target, err = NewDurableStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if got, _ := target.ListEntries(ctx); len(got) != 2 {
		t.Fatalf("confirmed batch lost: %+v", got)
	}
}

func TestBatchProtocolFourRefusesThree(t *testing.T) {
	if StateProtocolVersion != (ProtocolVersion{Major: 4}) {
		t.Fatalf("version %v", StateProtocolVersion)
	}
	store, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	engine, _ := NewGossipEngine(GossipConfig{NodeID: "reader", Store: store, Syncer: loopSyncer{}})
	handler, err := NewHTTPHandler(HTTPHandlerConfig{NodeID: "reader", Engine: engine, AuthToken: "test"})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"push", "pull"} {
		reqBody := map[string]any{"protocol_version": ProtocolVersion{Major: 3}, "policy_id": store.Policy().ID(), "source": "writer"}
		body, _ := json.Marshal(reqBody)
		req := httptest.NewRequest(http.MethodPost, "/state/v1/"+path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer test")
		req.Header.Set("X-Outpost-Node-ID", "writer")
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		if rr.Code != http.StatusUpgradeRequired {
			t.Fatalf("%s: %d %s", path, rr.Code, rr.Body.String())
		}
	}
}

type batchPageSyncer struct {
	loopSyncer
	beforePage func()
	fail       bool
}

func (s *batchPageSyncer) PullSnapshot(ctx context.Context, addr string, req PullRequest) (*PullResponse, error) {
	if req.StartKey == nil {
		if s.beforePage != nil {
			s.beforePage()
		}
		if s.fail && req.SincePosition > 0 {
			return nil, errors.New("partition during snapshot")
		}
		req.Limit = 1
	}
	return s.loopSyncer.PullSnapshot(ctx, addr, req)
}

func TestBatchForced410SnapshotPartitionAndRetry(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	net := newLoopNet()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock, TombstoneRetention: time.Minute})
	stale, err := source.Put(ctx, "obsolete", nil)
	if err != nil {
		t.Fatal(err)
	}
	source.Delete(ctx, "obsolete")
	clock.now += 120000
	if _, err = source.CollectTombstones(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}, {Key: "c"}}); err != nil {
		t.Fatal(err)
	}
	server, err := NewGossipEngine(GossipConfig{NodeID: "writer", Store: source, Syncer: loopSyncer{net: net}})
	if err != nil {
		t.Fatal(err)
	}
	net.engines["writer"] = server
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: clock})
	if _, err = target.Apply(ctx, stale); err != nil {
		t.Fatal(err)
	}
	pages := 0
	syncer := &batchPageSyncer{loopSyncer: loopSyncer{net: net}, fail: true, beforePage: func() {
		pages++
		got, _ := target.ListEntries(ctx)
		for _, e := range got {
			if e.Batch != nil {
				t.Fatal("snapshot exposed half batch")
			}
		}
	}}
	client, err := NewGossipEngine(GossipConfig{NodeID: "reader", Store: target, Syncer: syncer, PeerProvider: NewStaticPeerProvider([]string{"writer"})})
	if err != nil {
		t.Fatal(err)
	}
	if err = client.AntiEntropyOnce(ctx); err == nil {
		t.Fatal("partition not reported")
	}
	if pages < 2 {
		t.Fatal("410 did not start paged resync")
	}
	if got, _ := target.ListEntries(ctx); len(got) != 1 || got[0].Key != "obsolete" {
		t.Fatalf("partial resync: %+v", got)
	}
	syncer.fail = false
	syncer.beforePage = nil
	if err = client.resyncFrom(ctx, "writer", source.GCHorizon()); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 3 {
		t.Fatalf("resync failed to complete: %+v", got)
	}
}

func TestBatchBytesLimitAndConsumerCursor(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", MaxBatchBytes: 2 << 20})
	mutations := []BatchMutation{{Key: "a", Value: bytes.Repeat([]byte("x"), 300<<10)}, {Key: "b", Value: bytes.Repeat([]byte("y"), 300<<10)}}
	batch, err := source.PutBatch(ctx, mutations)
	if err != nil {
		t.Fatal(err)
	}
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	target.Apply(ctx, batch[0])
	cursor := target.CurrentPosition()
	target.Put(ctx, "unrelated", nil)
	cursor = target.CurrentPosition()
	if _, err = target.Apply(ctx, batch[1]); err != nil {
		t.Fatal(err)
	}
	got, err := target.ChangesSince(ctx, cursor, 1)
	if err != nil || len(got) != 2 {
		t.Fatalf("late completion skipped or split at cursor %d: %+v %v", cursor, got, err)
	}
	page, err := source.ChangesSinceBytes(ctx, 0, 768<<10)
	if err != nil || len(page) != 1 {
		t.Fatalf("batch not split by byte pager: %d %v", len(page), err)
	}
	limited, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "limited", MaxBatchBytes: 1024})
	if _, err = limited.PutBatch(ctx, mutations); !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("limit: %v", err)
	}
	if got, _ := limited.ListEntries(ctx); len(got) != 0 {
		t.Fatal("oversize batch visible")
	}
	for _, bad := range [][]BatchMutation{nil, {{Key: "a"}, {Key: "a"}}, {{Key: "a"}, {Key: ""}}} {
		if _, err = limited.PutBatch(ctx, bad); err == nil {
			t.Fatal("invalid batch accepted")
		}
	}
}

func TestBatchClockResetPublishedPartialAndRollback(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			ctx := context.Background()
			base := int64(1800000000000)
			calls := 0
			clock := PhysicalClockFunc(func() int64 {
				calls++
				if calls > 1 {
					return base + 3600000
				}
				return base
			})
			cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "writer", PhysicalClock: clock}
			source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "source", PhysicalClock: clock})
			batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
			if err != nil {
				t.Fatal(err)
			}
			now := base + 3600000
			cfg.PhysicalClock = PhysicalClockFunc(func() int64 { return now })
			target, err := NewDurableStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range batch {
				if _, err = target.Apply(ctx, e); err != nil {
					t.Fatal(err)
				}
			}
			target.Close()
			now = base
			reset := ClockResetConfig{Dir: cfg.Dir, Reference: cfg.PhysicalClock}
			if fail {
				reset.compactionHook = func(step string) error {
					if step == compactStepRename {
						return errors.New("rename unavailable")
					}
					return nil
				}
			}
			result, err := ResetDurableClock(ctx, reset)
			if fail && err == nil {
				t.Fatal("reset failure hidden")
			}
			if !fail && (err != nil || result.Purged != 2 || result.Archived != 2) {
				t.Fatalf("reset: %+v %v", result, err)
			}
			target, err = NewDurableStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer target.Close()
			got, _ := target.ListEntries(ctx)
			want := 1
			if fail {
				want = 2
			}
			if len(got) != want {
				t.Fatalf("published survivors/rollback: %+v", got)
			}
			if !fail {
				if _, err = target.PutBatch(ctx, []BatchMutation{{Key: "after/1"}, {Key: "after/2"}}); err != nil {
					t.Fatal(err)
				}
				if _, err = target.Compact(ctx); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestBatchLogFailuresAreAtomic(t *testing.T) {
	for _, mode := range []string{"write", "short", "sync"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			fault := &logFault{}
			cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "writer", wrapLog: fault.wrap}
			target, err := NewDurableStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			fault.arm(func(f *logFault) {
				switch mode {
				case "write":
					f.failWrites = 1
				case "short":
					f.shortWrites = 1
				case "sync":
					f.failSyncs = 1
				}
			})
			notices := 0
			target.ObserveChanges(func(Change) { notices++ })
			if _, err = target.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}}); err == nil {
				t.Fatal("disk failure hidden")
			}
			if got, _ := target.ListEntries(ctx); len(got) != 0 || notices != 0 {
				t.Fatal("failed commit published")
			}
			target.Close()
			target, err = NewDurableStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer target.Close()
			if got, _ := target.ListEntries(ctx); len(got) != 0 {
				t.Fatal("failed commit recovered")
			}
		})
	}
}

func TestBatchClockRefusalPinsGCWithReceiptCursorAdvanced(t *testing.T) {
	ctx := context.Background()
	base := int64(1000000)
	calls := 0
	senderNow := base + 3600000
	clock := PhysicalClockFunc(func() int64 {
		calls++
		if calls > 1 {
			return senderNow
		}
		return base
	})
	sender, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock, TombstoneRetention: time.Minute})
	batch, err := sender.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b", Deleted: true}})
	if err != nil {
		t.Fatal(err)
	}
	receiver, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: &fixedPhysicalClock{now: base}})
	_, pusher, addr := clockHTTPPair(t, receiver, sender)
	if err = pusher.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	status := peerStatusFor(t, pusher, addr)
	if status.AcknowledgedPosition < batch[1].Position || status.GCConfirmedPosition >= batch[1].Position {
		t.Fatalf("receipt/refusal prefix: %+v", status)
	}
	if got, _ := receiver.ListEntries(ctx); len(got) != 0 {
		t.Fatal("refused member yielded half a batch")
	}
	senderNow += 120000
	if gc, err := pusher.CollectTombstones(ctx); err != nil || gc.Collected != 0 || gc.Blocked != 2 {
		t.Fatalf("GC crossed refusal: %+v %v", gc, err)
	}
}

func TestBatchSnapshotReadersNeverObservePartialCommit(t *testing.T) {
	ctx := context.Background()
	store, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 50; i++ {
			v := []byte(fmt.Sprint(i))
			if _, err := store.PutBatch(ctx, []BatchMutation{{Key: "a", Value: v}, {Key: "b", Value: v}}); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			return
		default:
			entries, err := store.ListEntries(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 && (len(entries) != 2 || !bytes.Equal(entries[0].Value, entries[1].Value)) {
				t.Fatalf("partial snapshot: %+v", entries)
			}
		}
	}
}

func TestBatchFinalArchiveFailureRetainsPendingReceipt(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	fault := &logFault{}
	target, err := NewDurableStore(DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader", PhysicalClock: clock, wrapResyncArchive: fault.wrap})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock})
	batch, _ := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	if _, err = target.applySnapshotPage(ctx, batch[:1]); err != nil {
		t.Fatal(err)
	}
	fault.arm(func(f *logFault) { f.failSyncs = 1 })
	if _, err = target.finishResync(ctx, nil, batch[1].Version.HLC); err == nil {
		t.Fatal("archive failure hidden")
	}
	if !target.GCHorizon().isZero() {
		t.Fatal("archive failure adopted horizon")
	}
	if ok, _ := target.HasKey(ctx, "a"); !ok {
		t.Fatal("archive failure purged receipt")
	}
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatal("archive failure published batch")
	}
}

func FuzzBatchArrival(f *testing.F) {
	f.Add([]byte{3, 0, 2, 1}, uint8(1))
	f.Add([]byte{0, 1, 2, 3}, uint8(2))
	f.Add([]byte{1, 1, 1}, uint8(3))
	f.Fuzz(func(t *testing.T, order []byte, width uint8) {
		if len(order) > 128 {
			order = order[:128]
		}
		ctx := context.Background()
		source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
		target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
		batch, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}, {Key: "c"}, {Key: "d"}})
		if err != nil {
			t.Fatal(err)
		}
		delivered := [4]bool{}
		notices := 0
		target.ObserveChanges(func(Change) { notices++ })
		// Append all members to guarantee eventual completion after arbitrary
		// duplicate/reordered deliveries, with arbitrary snapshot page boundaries.
		order = append(append([]byte(nil), order...), 0, 1, 2, 3)
		pageWidth := int(width%4) + 1
		for i := 0; i < len(order); {
			end := i + pageWidth
			if end > len(order) {
				end = len(order)
			}
			var page []Entry
			for _, index := range order[i:end] {
				j := int(index % 4)
				delivered[j] = true
				page = append(page, batch[j])
			}
			if _, err := target.applySnapshotPage(ctx, page); err != nil {
				t.Fatal(err)
			}
			complete := delivered[0] && delivered[1] && delivered[2] && delivered[3]
			got, _ := target.ListEntries(ctx)
			if (!complete && len(got) != 0) || (complete && (len(got) != 4 || notices != 1)) {
				t.Fatalf("arrival invariant: complete=%v visible=%d notices=%d", complete, len(got), notices)
			}
			i = end
		}
	})
}

func TestBatchResyncPurgeDoesNotNotifyHiddenMember(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	batch, _ := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}})
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	target.Apply(ctx, batch[0])
	notices := 0
	target.Observe(func(Entry) { notices++ })
	target.ObserveChanges(func(Change) { notices++ })
	if _, err := target.finishResync(ctx, nil, batch[0].Version.HLC); err != nil {
		t.Fatal(err)
	}
	if notices != 0 {
		t.Fatalf("purging hidden receipt notified readers %d times", notices)
	}
}

func TestBatchCollectedDeleteKeepsOldViewUntilCompletionAndInvalidatesCursor(t *testing.T) {
	ctx := context.Background()
	clock := &fixedPhysicalClock{now: 1000000}
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer", PhysicalClock: clock})
	batch, _ := source.PutBatch(ctx, []BatchMutation{{Key: "a", Deleted: true}, {Key: "b"}})
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader", PhysicalClock: clock, TombstoneRetention: time.Minute})
	old := batch[0]
	old.Batch = nil
	old.Deleted = false
	old.Value = []byte("old")
	old.Version.HLC.WallMS--
	if _, err := target.Apply(ctx, old); err != nil {
		t.Fatal(err)
	}
	if _, err := target.Apply(ctx, batch[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := target.Put(ctx, "unrelated", nil); err != nil {
		t.Fatal(err)
	}
	cursor := target.CurrentPosition()
	clock.now += 120000
	if _, err := target.CollectTombstones(ctx); err != nil {
		t.Fatal(err)
	}
	if e, ok, _ := target.Get(ctx, "a"); !ok || string(e.Value) != "old" {
		t.Fatal("collection exposed incomplete delete batch")
	}
	if _, err := target.Apply(ctx, batch[1]); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := target.Get(ctx, "a"); ok {
		t.Fatal("completed collected delete did not remove old value")
	}
	if !target.CheckConsumerPosition(cursor).NeedsSnapshot {
		t.Fatal("consumer can miss a delete published after its receipt was collected")
	}
}

func TestBatchReplicationCanReportIdleCaughtUp(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	target, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "reader"})
	if _, err := source.PutBatch(ctx, []BatchMutation{{Key: "a"}, {Key: "b"}}); err != nil {
		t.Fatal(err)
	}
	_, engine, addr := clockHTTPPair(t, target, source)
	if err := engine.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if status := peerStatusFor(t, engine, addr); !status.OutboundCaughtUp {
		t.Fatalf("batch publication left an unacknowledgeable cursor gap: %+v", status)
	}
}
