package state_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

// A real state page competes with three P2 producers and continuously offered
// P1 at a shaped capacity. Its bytes keep moving beyond 10 s;
// only a remote Store acknowledgement may advance the gossip cursor.
func TestPeerReplicationProgressUnderMixedLoad(t *testing.T) {
	const (
		capacity   = 64 << 10
		chunkBytes = 4096
		assetBytes = 185 << 10
	)
	// Each value is base64 in the state JSON, then that JSON is base64 in
	// the peer HTTP codec. Ignore metadata and all competing traffic, and
	// allow one immediately granted chunk: even this lower bound must take
	// at least 15 s, independently of scheduler fairness or host speed.
	minimumPageBytes := base64.StdEncoding.EncodedLen(3 * base64.StdEncoding.EncodedLen(assetBytes))
	minimumTransfer := time.Duration(minimumPageBytes-chunkBytes) * time.Second / capacity
	if minimumTransfer < 15*time.Second {
		t.Fatalf("fixture page serialization lower bound %s < 15s", minimumTransfer)
	}
	t.Logf("page >= %d bytes, capacity=%d B/s, serialization >= %s", minimumPageBytes, capacity, minimumTransfer)
	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()
	source, _ := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: "a"})
	target, _ := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: "b"})
	for i := range 3 {
		if _, err := source.Put(ctx, fmt.Sprintf("asset/%d", i), bytes.Repeat([]byte("x"), assetBytes)); err != nil {
			t.Fatal(err)
		}
	}
	scheduler, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: capacity, ChunkBytes: chunkBytes, P1Percent: 30})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	client := &peer.Client{Egress: scheduler, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}}
	wire, err := state.NewPeerSyncer(state.PeerSyncerConfig{NodeID: "a", Service: "state", Transport: client})
	if err != nil {
		t.Fatal(err)
	}
	inbound, err := state.NewGossipEngine(state.GossipConfig{NodeID: "b", Store: target, Syncer: wire})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := state.NewPeerHandler(state.PeerHandlerConfig{NodeID: "b", Engine: inbound})
	if err != nil {
		t.Fatal(err)
	}
	server := peer.Serve(ctx, ln, func(context.Context, net.Conn) (string, error) { return "a", nil }, func(ctx context.Context, r peer.Request) ([]byte, error) {
		if r.Service == "state" {
			return handler(ctx, r)
		}
		return []byte("remote-ack"), nil
	}, nil)
	defer server.Close()
	load, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()
	for i, class := range []peer.Class{peer.P1, peer.P2, peer.P2, peer.P2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for load.Err() == nil {
				// Keep all classes continuously offered, with short competing
				// frames so a low-rate fixture doesn't add 30 s idle stalls.
				if _, err := client.Message(load, fmt.Sprintf("load%d", i), "load", class, make([]byte, 16<<10)); err != nil {
					if load.Err() == nil {
						t.Errorf("competing writer %d: %v", i, err)
					}
					return
				}
			}
		}()
	}
	// Native counters establish that every competing writer has started.
	for len(scheduler.Samples()) < 4 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	engine, err := state.NewGossipEngine(state.GossipConfig{NodeID: "a", Store: source, Syncer: wire, PeerProvider: state.NewStaticPeerProvider([]string{"b"})})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := engine.SyncOnce(ctx); err != nil {
		t.Fatalf("replication page aborted after %s while P1/P2 are offered: %v", time.Since(start), err)
	}
	if time.Since(start) <= 10*time.Second {
		t.Fatal("fixture did not cross the inherited 10s deadline")
	}
	if time.Since(start) < minimumTransfer {
		t.Fatal("fixture completed before its page serialization lower bound")
	}
	entries, err := target.ListEntries(ctx)
	if err != nil || len(entries) != 3 {
		t.Fatalf("remote assets=%d err=%v", len(entries), err)
	}
	for _, entry := range entries {
		if !bytes.Equal(entry.Value, bytes.Repeat([]byte("x"), assetBytes)) {
			t.Fatalf("incomplete remote payload for %s", entry.Key)
		}
	}
	status, err := engine.ReplicationStatus(ctx)
	if err != nil || len(status.Peers) != 1 || status.Peers[0].AcknowledgedPosition != source.CurrentPosition() {
		t.Fatalf("remote acknowledgement did not advance cursor: %+v %v", status, err)
	}
	t.Logf("remote Store received %d fresh assets in %s; egress=%+v", len(entries), time.Since(start), scheduler.Samples())
}
