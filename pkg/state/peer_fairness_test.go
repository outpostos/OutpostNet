package state_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

// Fresh replication must reach every destination during mixed page traffic.
// Every request uses the same scheduler, including the loaded destination.
func TestPeerReplicationFairShareWithPageProducers(t *testing.T) { runReplicationFairShare(t, false) }
func TestPeerReplicationSustainedMixedLoadWindow(t *testing.T)   { runReplicationFairShare(t, true) }
func runReplicationFairShare(t *testing.T, sustained bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	var traceMu sync.Mutex
	type observed struct {
		node  string
		event peer.FlowEvent
	}
	var events []observed
	observedContext := func(node string) context.Context {
		return peer.WithFlowObserver(ctx, func(e peer.FlowEvent) { traceMu.Lock(); events = append(events, observed{node, e}); traceMu.Unlock() })
	}
	scheduler, err := peer.NewScheduler(observedContext("node1"), peer.EgressConfig{BytesPerSecond: 524288, ChunkBytes: 4096, P1Percent: 30})
	if err != nil {
		t.Fatal(err)
	}
	source, _ := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: "node1"})
	targets := map[string]state.Store{}
	handlers := map[string]peer.MessageHandler{}
	for _, node := range []string{"node0", "node3", "node4"} {
		target, _ := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: node})
		targets[node] = target
		receiverWire, err := state.NewHTTPSyncer(state.HTTPSyncerConfig{NodeID: node, AuthToken: "fixture"})
		if err != nil {
			t.Fatal(err)
		}
		engine, err := state.NewGossipEngine(state.GossipConfig{NodeID: node, Store: target, Syncer: receiverWire})
		if err != nil {
			t.Fatal(err)
		}
		handler, err := state.NewPeerHandler(state.PeerHandlerConfig{NodeID: node, Engine: engine})
		if err != nil {
			t.Fatal(err)
		}
		handlers[node] = handler
	}
	ca, key, err := tlsutil.GenerateCA(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := tls.X509KeyPair(ca, key)
	if err != nil {
		t.Fatal(err)
	}
	listeners := map[string]net.Listener{}
	for _, node := range []string{"node1", "node0", "node3", "node4"} {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[node] = ln
	}
	pools := map[string]*peer.ResidentTransport{}
	for _, node := range []string{"node1", "node0", "node3", "node4"} {
		cert, key, err := tlsutil.IssueNode(issuer, node, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		pair, err := tls.X509KeyPair(cert, key)
		if err != nil {
			t.Fatal(err)
		}
		identity, err := tlsutil.NewIdentity(pair, ca, node, nil)
		if err != nil {
			t.Fatal(err)
		}
		pool, err := peer.NewResidentTransport(observedContext(node), identity, func(ctx context.Context, dest, _ string) (io.ReadWriteCloser, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", listeners[dest].Addr().String())
		}, func() map[string]bool {
			if node == "node1" {
				return map[string]bool{"node0": true, "node3": true, "node4": true}
			}
			return map[string]bool{"node1": true}
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		budget := scheduler
		if node != "node1" {
			budget, err = peer.NewScheduler(observedContext(node), peer.EgressConfig{})
			if err != nil {
				t.Fatal(err)
			}
		}
		pool.Egress = budget
		pools[node] = pool
		server := peer.ServeResidentTunnel(observedContext(node), listeners[node], pool, func(ctx context.Context, r peer.Request) ([]byte, error) {
			if r.Service == "state" {
				return handlers[r.Node](ctx, r)
			}
			return []byte("ack"), nil
		}, nil, budget)
		defer server.Close()
	}
	client := pools["node1"]
	// Membership reconciliation runs in the background. Observe native session
	// readiness before opening any business call; do not retry workload failures.
	for {
		ready := 0
		for _, sample := range client.Samples() {
			if sample.Ready {
				ready++
			}
		}
		if ready == 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("resident sessions not ready", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	for _, node := range []string{"node0", "node3", "node4"} {
		if _, err := client.Message(ctx, node, "pages", peer.P1, nil); err != nil {
			t.Fatal(err)
		}
	}
	wire, err := state.NewPeerSyncer(state.PeerSyncerConfig{NodeID: "node1", Service: "state", Transport: client})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := state.NewGossipEngine(state.GossipConfig{NodeID: "node1", Store: source, Syncer: wire, PeerProvider: state.NewStaticPeerProvider([]string{"node0", "node3", "node4"}), Interval: 100 * time.Millisecond, AntiEntropyInterval: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	load, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()
	for _, class := range []peer.Class{peer.P1, peer.P1, peer.P2, peer.P2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for load.Err() == nil {
				if _, err := client.Message(load, "node3", "pages", class, make([]byte, 768<<10)); err != nil {
					if load.Err() == nil {
						t.Errorf("producer: %v", err)
					}
					return
				}
			}
		}()
	}
	// All four bounded frames must reach the native ready queue first.
	for {
		traceMu.Lock()
		ready := map[uint64]bool{}
		for _, row := range events {
			e := row.event
			if row.node == "node1" && e.Service == "pages" && e.Kind == "queued" && e.Class >= peer.P1 {
				ready[e.Flow] = true
			}
		}
		traceMu.Unlock()
		if len(ready) >= 4 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	start := time.Now()
	if sustained {
		window, end := context.WithTimeout(ctx, 30*time.Second)
		defer end()
		run, stopEngine := context.WithCancel(ctx)
		engineDone := make(chan error, 1)
		go func() { engineDone <- engine.Run(run) }()
		ticker := time.NewTicker(100 * time.Millisecond)
		for i := 0; window.Err() == nil; i++ {
			if _, err := source.Put(window, fmt.Sprintf("fresh/%d", i), bytes.Repeat([]byte("x"), 4096)); err != nil && window.Err() == nil {
				t.Error(err)
			}
			select {
			case <-window.Done():
			case <-ticker.C:
			}
		}
		ticker.Stop()
		stopEngine()
		if err := <-engineDone; err != nil {
			t.Error(err)
		}
		for node, target := range targets {
			entries, err := target.ListEntries(ctx)
			if err != nil || len(entries) == 0 {
				t.Errorf("%s no in-window fresh assets: %v", node, err)
			}
			t.Logf("NET128 arrivals peer=%s assets=%d", node, len(entries))
		}
		stop()
		wg.Wait()
		traceMu.Lock()
		defer traceMu.Unlock()
		type key struct {
			node, peer, service, direction, kind string
			class                                peer.Class
			flow                                 uint64
			second                               int
		}
		totals := map[key]int{}
		for _, row := range events {
			e := row.event
			if e.At.Before(start) || !e.At.Before(start.Add(30*time.Second)) {
				continue
			}
			k := key{row.node, e.Peer, e.Service, e.Direction, e.Kind, e.Class, e.Flow, int(e.At.Sub(start) / time.Second)}
			totals[k] += e.Bytes
		}
		for k, n := range totals {
			t.Logf("NET128 flow node=%s peer=%s class=P%d service=%s direction=%s flow=%d second=%d kind=%s bytes=%d", k.node, k.peer, k.class, k.service, k.direction, k.flow, k.second, k.kind, n)
		}
		return
	}
	measured, endWindow := context.WithTimeout(ctx, 2*time.Second)
	defer endWindow()
	for i := range 5 {
		if _, err := source.Put(ctx, fmt.Sprintf("fresh/%d", i), bytes.Repeat([]byte("x"), 1024)); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.SyncOnce(measured); err != nil {
		t.Fatalf("replication under page load: %v; samples=%+v", err, scheduler.Samples())
	}
	status, err := engine.ReplicationStatus(ctx)
	if err != nil || len(status.Peers) != 3 {
		t.Fatalf("missing acknowledged peers: %+v %v", status, err)
	}
	for _, p := range status.Peers {
		if p.AcknowledgedPosition != source.CurrentPosition() {
			t.Errorf("unacknowledged %s cursor: %+v", p.Peer, p)
		}
	}
	for node, target := range targets {
		entries, err := target.ListEntries(ctx)
		if err != nil || len(entries) != 5 {
			t.Errorf("%s fresh arrivals=%d: %v", node, len(entries), err)
		}
	}
	t.Logf("fresh replication to all three peers in %s; samples=%+v", time.Since(start), scheduler.Samples())
}
