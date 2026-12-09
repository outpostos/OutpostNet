package peer_test

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

type heldEgressWriter struct {
	ctx     context.Context
	name    string
	entered chan<- string
	resume  <-chan struct{}
}

func (*heldEgressWriter) Read([]byte) (int, error) { return 0, io.EOF }
func (*heldEgressWriter) Close() error             { return nil }
func (w *heldEgressWriter) Write(b []byte) (int, error) {
	select {
	case w.entered <- w.name:
	case <-w.ctx.Done():
		return 0, w.ctx.Err()
	}
	select {
	case <-w.resume:
		return len(b), nil
	case <-w.ctx.Done():
		return 0, w.ctx.Err()
	}
}

// The same peer carries P1 and a P2 page. While its P1 write is blocked,
// another peer borrows the link. That ineligible interval must not erase the
// P1 service already paid for and let P1 repeatedly jump ahead of the page.
func TestEgressP2ProgressAfterBusyPeerInterval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	var writers sync.WaitGroup
	defer func() { cancel(); writers.Wait() }()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 81920, ChunkBytes: 4096, P0BurstBytes: 4096, P0Sources: []string{"boot"}})
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan string, 4)
	boot, p1, other := make(chan struct{}), make(chan struct{}), make(chan struct{})
	launch := func(node, name string, class peer.Class, size int, resume <-chan struct{}) {
		writers.Add(1)
		go func() {
			defer writers.Done()
			_, _ = s.Wrap(ctx, node, name, class, &heldEgressWriter{ctx, name, entered, resume}).Write(make([]byte, size))
		}()
	}
	next := func(want string) {
		t.Helper()
		select {
		case got := <-entered:
			if got != want {
				t.Fatalf("P2 page starved: next writer=%s, want %s", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", want, ctx.Err())
		}
	}
	waitQueued := func(bytes uint64) {
		t.Helper()
		for {
			for _, v := range s.Samples() {
				if v.Peer == "a" && v.QueuedBytes == bytes {
					return
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal("chunks did not become ready")
			case <-time.After(time.Millisecond):
			}
		}
	}
	launch("a", "boot", peer.P0, 4096, boot)
	next("boot")
	launch("a", "p1", peer.P1, 8192, p1)
	page := make(chan struct{})
	launch("a", "page", peer.P2, 4096, page)
	waitQueued(8192)
	close(boot)
	next("p1")
	launch("b", "other", peer.P2, 4096, other)
	next("other")
	// Keep b physically busy, and make a's next P1 chunk ready before its
	// next permit. Both classes on a are now eligible, just as before the gap.
	p1 <- struct{}{}
	waitQueued(8192)
	next("page")
	close(page)
	close(p1)
	close(other)
}
