package peer_test

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

// Native flow evidence must distinguish concurrent services on the same peer,
// and report actual receiver bytes independently from writer grants.
func TestFlowAccountingIncludesGrantsWritesAndReceives(t *testing.T) {
	var mu sync.Mutex
	var events []peer.FlowEvent
	ctx, cancel := context.WithCancel(peer.WithFlowObserver(context.Background(), func(e peer.FlowEvent) { mu.Lock(); events = append(events, e); mu.Unlock() }))
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{ChunkBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := peer.Serve(ctx, ln, func(context.Context, net.Conn) (string, error) { return "a", nil }, func(_ context.Context, r peer.Request) ([]byte, error) { return []byte("remote-ack"), nil }, nil, s)
	defer server.Close()
	wire := &peer.Client{Egress: s, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}}
	for _, service := range []string{"state", "pages"} {
		if _, err := wire.Message(ctx, "b", service, peer.P2, make([]byte, 9000)); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, service := range []string{"state", "pages"} {
		totals := map[string]int{}
		flows := map[string]uint64{}
		for _, e := range events {
			if e.Service == service && e.Direction == "request" {
				totals[e.Kind] += e.Bytes
				if e.Flow == 0 || e.At.IsZero() {
					t.Fatalf("missing identity/timestamp: %+v", e)
				}
				flows[e.Kind] = e.Flow
			}
		}
		if totals["granted"] < 9000 || totals["granted"] != totals["written"] || totals["written"] != totals["received"] {
			t.Errorf("%s counters: %v", service, totals)
		}
		if flows["granted"] != flows["received"] {
			t.Errorf("receiver lost exchange correlation: %v", flows)
		}
	}
}

// Granting a chunk does not prove that all its bytes reached the writer.
func TestFlowAccountingPreservesShortWrites(t *testing.T) {
	var events []peer.FlowEvent
	var mu sync.Mutex
	ctx, cancel := context.WithCancel(peer.WithFlowObserver(context.Background(), func(e peer.FlowEvent) { mu.Lock(); events = append(events, e); mu.Unlock() }))
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{ChunkBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	sink := &shortFlowSink{}
	w := s.Wrap(ctx, "b", "state", peer.P2, sink)
	defer w.Close()
	if n, err := w.Write(make([]byte, 100)); n != 7 || err == nil {
		t.Fatalf("short write: %d %v", n, err)
	}
	// The native grant callback can run concurrently with the physical writer.
	deadline := time.After(time.Second)
	for {
		mu.Lock()
		totals := map[string]int{}
		for _, e := range events {
			totals[e.Kind] += e.Bytes
		}
		mu.Unlock()
		if totals["granted"] == 100 && totals["written"] == 7 {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("grant and write counters: %v", totals)
		case <-time.After(time.Millisecond):
		}
	}
}

type shortFlowSink struct{}

func (*shortFlowSink) Read([]byte) (int, error)  { return 0, io.EOF }
func (*shortFlowSink) Write([]byte) (int, error) { return 7, io.ErrUnexpectedEOF }
func (*shortFlowSink) Close() error              { return nil }
