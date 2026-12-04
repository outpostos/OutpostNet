package state_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/state"
)

type staggeredGCStore interface {
	state.Store
	state.BatchStore
	state.ReplicationReadStore
	GCHorizon() state.Timestamp
	CollectTombstones(context.Context) (state.TombstoneGCResult, error)
}

type staggeredGCCounts struct {
	resyncs atomic.Int64
	purged  atomic.Int64
	gone    atomic.Int64
	pushes  atomic.Int64
	hashes  atomic.Int64
	digests atomic.Int64
}

type staggeredGCLogHandler struct {
	slog.Handler
	counts *staggeredGCCounts
}

func (handler staggeredGCLogHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == "state gossip: resynced from peer snapshot" {
		handler.counts.resyncs.Add(1)
	}
	if strings.HasPrefix(record.Message, "state: resync purged entry") {
		handler.counts.purged.Add(1)
	}
	return handler.Handler.Handle(ctx, record)
}

func TestStaggeredGCManifestsMatchOrdinaryTombstones(t *testing.T) {
	testStaggeredGCMatrix(t, true)
}

func TestFirstHorizonAdoptionManifestsMatchOrdinaryTombstones(t *testing.T) {
	testStaggeredGCMatrix(t, false)
}

func testStaggeredGCMatrix(t *testing.T, establishedHorizon bool) {
	t.Helper()
	for _, storage := range []string{"memory", "durable"} {
		for _, path := range []string{"push", "complete-digest", "interval-hash"} {
			for _, receipt := range []string{"manifest", "tombstone"} {
				t.Run(storage+"/"+path+"/"+receipt, func(t *testing.T) {
					testStaggeredGC(t, storage, path, receipt, establishedHorizon)
				})
			}
		}
	}
}

func testStaggeredGC(t *testing.T, storage, path, receipt string, establishedHorizon bool) {
	t.Helper()
	ctx := context.Background()
	var now atomic.Int64
	now.Store(time.Date(2026, 10, 3, 0, 0, 0, 0, time.UTC).UnixMilli())
	counts := &staggeredGCCounts{}
	previous := slog.Default()
	slog.SetDefault(slog.New(staggeredGCLogHandler{
		Handler: slog.NewTextHandler(io.Discard, nil),
		counts:  counts,
	}))
	t.Cleanup(func() { slog.SetDefault(previous) })
	type peer struct {
		store  staggeredGCStore
		engine *state.GossipEngine
		http   *httptest.Server
		peers  []string
	}
	makePeer := func(id string) *peer {
		t.Helper()
		node := &peer{}
		if storage == "durable" {
			store, err := state.NewDurableStore(state.DurableStoreConfig{
				Dir: t.TempDir(), NodeID: id, PhysicalClock: state.PhysicalClockFunc(now.Load),
				TombstoneRetention: 4 * time.Hour,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			})
			node.store = store
		} else {
			store, err := state.NewMemoryStore(state.MemoryStoreConfig{
				NodeID: id, PhysicalClock: state.PhysicalClockFunc(now.Load), TombstoneRetention: 4 * time.Hour,
			})
			if err != nil {
				t.Fatal(err)
			}
			node.store = store
		}
		if establishedHorizon {
			now.Add(-(5 * time.Hour).Milliseconds())
			if _, err := node.store.Delete(ctx, "horizon-seed"); err != nil {
				t.Fatal(err)
			}
			now.Add((5 * time.Hour).Milliseconds())
			if result, err := node.store.CollectTombstones(ctx); err != nil || result.Collected != 1 {
				t.Fatalf("establish horizon: result=%+v err=%v", result, err)
			}
		}
		wire, err := state.NewHTTPSyncer(state.HTTPSyncerConfig{NodeID: id, AuthToken: "staggered-gc-test"})
		if err != nil {
			t.Fatal(err)
		}
		digestBudget := int64(768 * 1024)
		if path == "complete-digest" {
			digestBudget = 1024
		}
		node.engine, err = state.NewGossipEngine(state.GossipConfig{
			NodeID: id, Store: node.store, Syncer: wire,
			PeerProvider: state.PeerProviderFunc(func() []string { return node.peers }),
			Interval:     time.Hour, AntiEntropyInterval: time.Hour,
			BackoffBase: time.Nanosecond, BackoffMax: time.Nanosecond, MaxDigestBytes: digestBudget,
		})
		if err != nil {
			t.Fatal(err)
		}
		handler, err := state.NewHTTPHandler(state.HTTPHandlerConfig{
			NodeID: id, Engine: node.engine, AuthToken: "staggered-gc-test",
		})
		if err != nil {
			t.Fatal(err)
		}
		node.http = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Path == state.PushPath {
				counts.pushes.Add(1)
			}
			if request.URL.Path == state.PullPath {
				raw, err := io.ReadAll(request.Body)
				if err != nil {
					http.Error(writer, err.Error(), http.StatusBadRequest)
					return
				}
				request.Body = io.NopCloser(bytes.NewReader(raw))
				var pull state.PullRequest
				if err := json.Unmarshal(raw, &pull); err != nil {
					http.Error(writer, err.Error(), http.StatusBadRequest)
					return
				}
				if pull.RangeHash != "" {
					counts.hashes.Add(1)
				} else if pull.StartKey != nil {
					counts.digests.Add(1)
				}
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code == http.StatusGone {
				counts.gone.Add(1)
			}
			for name, values := range response.Header() {
				writer.Header()[name] = values
			}
			writer.WriteHeader(response.Code)
			_, _ = writer.Write(response.Body.Bytes())
		}))
		t.Cleanup(node.http.Close)
		return node
	}
	collector, lagger := makePeer("collector"), makePeer("lagger")
	collector.peers, lagger.peers = []string{lagger.http.URL}, []string{collector.http.URL}
	rounds := func() {
		t.Helper()
		for range 2 {
			for _, node := range []*peer{collector, lagger} {
				if err := node.engine.SyncOnce(ctx); err != nil {
					t.Fatal(err)
				}
				if err := node.engine.AntiEntropyOnce(ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for index := range 64 {
		if _, err := collector.store.Put(ctx, fmt.Sprintf("padding/%02d", index), []byte("stable")); err != nil {
			t.Fatal(err)
		}
	}
	receiptKey := "obsolete"
	if receipt == "manifest" {
		if _, err := lagger.store.PutBatch(ctx, []state.BatchMutation{
			{Key: "one", Value: []byte("initial")}, {Key: "two", Value: []byte("initial")},
		}); err != nil {
			t.Fatal(err)
		}
	} else {
		for _, key := range []string{"one", "two"} {
			if _, err := lagger.store.Put(ctx, key, []byte("initial")); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := lagger.store.Delete(ctx, receiptKey); err != nil {
			t.Fatal(err)
		}
	}
	rounds()
	now.Add(time.Minute.Milliseconds())
	for _, key := range []string{"one", "two"} {
		if _, err := collector.store.Put(ctx, key, []byte("superseded")); err != nil {
			t.Fatal(err)
		}
	}
	rounds()
	digest, err := lagger.store.DigestRange(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	tombstones := 0
	for _, item := range digest {
		if item.Record.Deleted {
			tombstones++
			if receipt == "manifest" {
				receiptKey = item.Key
			}
		}
	}
	if tombstones != 1 || len(digest) != 67 {
		t.Fatalf("want one collectible receipt and 66 live keys: tombstones=%d keys=%d", tombstones, len(digest))
	}
	before := lagger.store.GCHorizon()
	if nonzero := before != (state.Timestamp{}); nonzero != establishedHorizon {
		t.Fatalf("unexpected starting horizon: %+v", before)
	}
	now.Add((4*time.Hour + time.Minute).Milliseconds())
	if result, err := collector.engine.CollectTombstones(ctx); err != nil || result.Collected != 1 {
		t.Fatalf("first maintenance: result=%+v err=%v", result, err)
	}
	if collector.store.GCHorizon().Compare(before) <= 0 {
		t.Fatal("collector did not advance beyond the lagger's horizon")
	}
	if counts.resyncs.Load() != 0 || counts.purged.Load() != 0 || counts.gone.Load() != 0 {
		t.Fatal("setup unexpectedly resynced or purged")
	}
	counts.pushes.Store(0)
	counts.hashes.Store(0)
	counts.digests.Store(0)
	if path == "push" {
		if _, err := lagger.store.Put(ctx, "one", []byte("superseded")); err != nil {
			t.Fatal(err)
		}
		if err := lagger.engine.SyncOnce(ctx); err != nil {
			t.Fatal(err)
		}
	} else if err := lagger.engine.AntiEntropyOnce(ctx); err != nil {
		t.Fatal(err)
	}
	switch path {
	case "push":
		if counts.pushes.Load() == 0 || counts.hashes.Load() != 0 || counts.digests.Load() != 0 {
			t.Fatal("push path did not execute exclusively")
		}
	case "complete-digest":
		if counts.digests.Load() == 0 || counts.hashes.Load() != 0 || counts.pushes.Load() != 0 {
			t.Fatal("complete-digest path did not execute exclusively")
		}
	case "interval-hash":
		if counts.hashes.Load() == 0 || counts.pushes.Load() != 0 {
			t.Fatal("interval-hash path did not issue a hash probe")
		}
		if establishedHorizon && counts.digests.Load() == 0 {
			t.Fatal("hash mismatch did not descend to complete leaf digests")
		}
	}
	want := int64(1)
	if establishedHorizon {
		want = 0
		if lagger.store.GCHorizon() != before {
			t.Fatal("lagger adopted a horizon during healthy exchange")
		}
		if found, err := lagger.store.HasKey(ctx, receiptKey); err != nil || !found {
			t.Fatalf("lagger lost its uncollected receipt: found=%v err=%v", found, err)
		}
		if result, err := lagger.engine.CollectTombstones(ctx); err != nil || result.Collected != 1 {
			t.Fatalf("independent maintenance: result=%+v err=%v", result, err)
		}
	} else if lagger.store.GCHorizon() != collector.store.GCHorizon() {
		t.Fatal("first resync did not adopt the collector's horizon")
	}
	if found, err := lagger.store.HasKey(ctx, receiptKey); err != nil || found {
		t.Fatalf("receipt survived collection or first-horizon adoption: found=%v err=%v", found, err)
	}
	for range 2 {
		rounds()
	}
	if counts.resyncs.Load() != want || counts.purged.Load() != want || counts.gone.Load() != want {
		t.Fatalf("want %d adoption(s): resync=%d purge=%d 410=%d", want,
			counts.resyncs.Load(), counts.purged.Load(), counts.gone.Load())
	}
	for _, node := range []*peer{collector, lagger} {
		entries, err := node.store.ListEntries(ctx)
		if err != nil || len(entries) != 66 {
			t.Fatalf("public entries: count=%d err=%v", len(entries), err)
		}
		for _, entry := range entries {
			expected := "stable"
			if entry.Key == "one" || entry.Key == "two" {
				expected = "superseded"
			} else if !strings.HasPrefix(entry.Key, "padding/") {
				t.Fatalf("unexpected public key: %q", entry.Key)
			}
			if entry.Deleted || string(entry.Value) != expected {
				t.Fatalf("public value changed: key=%q deleted=%v value=%q", entry.Key, entry.Deleted, entry.Value)
			}
		}
	}
	t.Logf("resync=%d purge=%d 410=%d; public values intact", counts.resyncs.Load(), counts.purged.Load(), counts.gone.Load())
}
