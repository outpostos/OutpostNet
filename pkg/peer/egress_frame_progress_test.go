package peer_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

type firstBodyGate struct {
	net.Conn
	ctx     context.Context
	once    sync.Once
	entered chan<- string
	name    string
	resume  <-chan struct{}
}

func (c *firstBodyGate) Write(b []byte) (int, error) {
	if len(b) > 4 {
		c.once.Do(func() {
			c.entered <- c.name
			select {
			case <-c.resume:
			case <-c.ctx.Done():
			}
		})
	}
	return c.Conn.Write(b)
}

// New exchanges must not keep a ready, bounded P2 page partially transmitted
// until its deadline. Exercise real framed messages and remote responses.
func TestEgressP2PageCompletesAmidNewExchanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 4 << 20, ChunkBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := peer.Serve(ctx, ln, nil, func(context.Context, peer.Request) ([]byte, error) { return []byte("remote-ack"), nil }, nil)
	defer server.Close()
	entered, resume := make(chan string, 17), make(chan struct{})
	wire := &peer.Client{Egress: s, Dial: func(ctx context.Context, node string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
		if err == nil {
			c = &firstBodyGate{Conn: c, ctx: ctx, entered: entered, name: node, resume: resume}
		}
		return c, err
	}}
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	result := make(chan error, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		out, err := wire.Message(ctx, "page", "opaque", peer.P2, make([]byte, 768<<10))
		if err == nil && string(out) != "remote-ack" {
			t.Error("missing remote response")
		}
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("page did not start")
	}
	for i := 0; i < 16; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			_, _ = wire.Message(ctx, fmt.Sprintf("other-%02d", i), "opaque", peer.P2, make([]byte, 768<<10))
		}()
	}
	// Each physical first body write is held at the network boundary. This
	// establishes all 17 live exchanges before releasing any full page.
	for range 16 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("competing exchange did not reach body write")
		}
	}
	close(resume)
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	// Seventeen 1 MiB encoded frames need at least 4.25s if chunk
	// rotation keeps all of them unfinished. An ordered first frame needs
	// about 0.25s. Leave scheduling margin without changing VM budgets.
	case <-time.After(3 * time.Second):
		t.Fatal("P2 page did not complete while new exchanges competed")
	}
}
