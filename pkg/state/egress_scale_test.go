package state_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

// Four replicas at RANGE-2 scale, then a batch whose P2 member pages precede
// its P1 control member/manifest. No external write may be needed to publish it.
func TestEgressBatchVisibilityAt200K(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	stores := make([]*state.MemoryStore, 4)
	for i := range stores {
		var err error
		stores[i], err = state.NewMemoryStore(state.MemoryStoreConfig{NodeID: fmt.Sprintf("node%d", i+1)})
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 199800; i++ {
		e, err := stores[0].Put(ctx, fmt.Sprintf("entity/%06d", i), []byte("steady"))
		if err != nil {
			t.Fatal(err)
		}
		for _, store := range stores[1:] {
			if _, err := store.Apply(ctx, e); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Log("four stores seeded with 199800 records")
	// The last batch takes the population to 200000 and crosses transport pages.
	mutations := make([]state.BatchMutation, 200)
	for i := range mutations {
		mutations[i] = state.BatchMutation{Key: fmt.Sprintf("entity/%06d", 199800+i), Value: bytes.Repeat([]byte("x"), 4096)}
	}
	mutations[199].Key = "control/final"
	cursor := stores[0].CurrentPosition()
	if _, err := stores[0].PutBatch(ctx, mutations); err != nil {
		t.Fatal(err)
	}
	entries, err := stores[0].ReplicationChangesSince(ctx, cursor, 0)
	if err != nil {
		t.Fatal(err)
	}
	sched, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 4 << 20, ChunkBytes: peer.MaxChunkBytes})
	if err != nil {
		t.Fatal(err)
	}
	for i, store := range stores[1:] {
		node := fmt.Sprintf("node%d", i+2)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		client := &peer.Client{Egress: sched, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
		}}
		wire, err := state.NewPeerSyncer(state.PeerSyncerConfig{NodeID: "node1", Service: "state", Transport: client, KeyClasses: map[string]peer.Class{"control/": peer.P1}})
		if err != nil {
			t.Fatal(err)
		}
		engine, err := state.NewGossipEngine(state.GossipConfig{NodeID: node, Store: store, Syncer: wire})
		if err != nil {
			t.Fatal(err)
		}
		handler, err := state.NewPeerHandler(state.PeerHandlerConfig{NodeID: node, Engine: engine})
		if err != nil {
			t.Fatal(err)
		}
		srv := peer.Serve(ctx, ln, func(context.Context, net.Conn) (string, error) { return "node1", nil }, handler, nil)
		defer srv.Close()
		loadCtx, stopLoad := context.WithCancel(ctx)
		var wg sync.WaitGroup
		var warmDone chan error
		started := time.Now()
		for first := 0; first < len(entries); first += 100 {
			last := min(first+100, len(entries))
			if last == len(entries) {
				// Hold the last borrowed P1 chunk until both the real manifest
				// frame and P2 chunks queue. This freezes the idle-to-backlogged
				// transition that otherwise depends on goroutine wake timing.
				warm := &heldWarmup{ctx: ctx, reached: make(chan struct{}), release: make(chan struct{})}
				warmDone = make(chan error, 1)
				go func() {
					_, err := sched.Wrap(ctx, node, "control", peer.P1, warm).Write(make([]byte, 4<<20))
					warmDone <- err
				}()
				select {
				case <-warm.reached:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				for range 2 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						_, _ = sched.Wrap(loadCtx, node, "bulk", peer.P2, discardStream{}).Write(make([]byte, 32<<20))
					}()
				}
				go func() { time.Sleep(50 * time.Millisecond); close(warm.release) }()
			}
			requestStarted := time.Now()
			pageCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			_, err := wire.Push(pageCtx, node, state.PushRequest{Entries: entries[first:last]})
			stop()
			if err != nil {
				t.Logf("failed page [%d:%d] after %s", first, last, time.Since(started))
				stopLoad()
				wg.Wait()
				t.Fatal(err)
			}
			if last == len(entries) {
				t.Logf("%s manifest remote acknowledgement: %s", node, time.Since(requestStarted))
			}
			if last < len(entries) {
				if _, ok, err := store.Get(ctx, mutations[0].Key); err != nil || ok {
					t.Fatal("partial batch visible", err)
				}
			}
		}
		stopLoad()
		wg.Wait()
		if err := <-warmDone; err != nil {
			t.Fatal(err)
		}
		for _, m := range mutations {
			e, ok, err := store.Get(ctx, m.Key)
			if err != nil || !ok || !bytes.Equal(e.Value, m.Value) {
				t.Fatalf("complete batch not visible on %s: %s %v", node, m.Key, err)
			}
		}
		t.Logf("%s: split P2/P1 batch visible; pages plus idle warmup: %s", node, time.Since(started))
	}
	var want [32]byte
	for i, store := range stores {
		entries, err := store.ListEntries(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 200000 {
			t.Fatalf("node%d has %d records", i+1, len(entries))
		}
		h := sha256.New()
		for _, e := range entries {
			fmt.Fprintf(h, "%s:%x\n", e.Key, e.Value)
		}
		var got [32]byte
		copy(got[:], h.Sum(nil))
		if i == 0 {
			want = got
		} else if got != want {
			t.Fatal("replica content hash differs")
		}
	}
}

type discardStream struct{}

func (discardStream) Read([]byte) (int, error)    { return 0, io.EOF }
func (discardStream) Write(p []byte) (int, error) { return len(p), nil }
func (discardStream) Close() error                { return nil }

// The warmup borrows four MiB while P2 is idle, then releases one held chunk.
type heldWarmup struct {
	ctx              context.Context
	bytes            int
	reached, release chan struct{}
}

func (w *heldWarmup) Read([]byte) (int, error) { return 0, io.EOF }
func (w *heldWarmup) Close() error             { return nil }
func (w *heldWarmup) Write(p []byte) (int, error) {
	w.bytes += len(p)
	if w.bytes == 4<<20 {
		close(w.reached)
		select {
		case <-w.release:
		case <-w.ctx.Done():
			return 0, w.ctx.Err()
		}
	}
	return len(p), nil
}
