package peer_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

// A controlled physical write lets demand change independently of dispatch
// and completion, without sleeps or assumptions about goroutine scheduling.
type heldEgressSink struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
	n       int
	err     error
}

func (*heldEgressSink) Read([]byte) (int, error) { return 0, io.EOF }
func (w *heldEgressSink) Close() error {
	w.once.Do(func() { close(w.release) })
	return nil
}
func (w *heldEgressSink) Write(b []byte) (int, error) {
	close(w.started)
	<-w.release
	return min(w.n, len(b)), w.err
}

func TestEgressBackloggedCountersExcludeIdleLending(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{ChunkBytes: 4096, P0Sources: []string{"urgent"}})
	if err != nil {
		t.Fatal(err)
	}
	writeOtherClasses := func() {
		t.Helper()
		for _, class := range []peer.Class{peer.P0, peer.P2, peer.P3} {
			if _, err := s.Wrap(ctx, "other", "urgent", class, &chunkSink{}).Write(make([]byte, 17)); err != nil {
				t.Fatal(err)
			}
		}
	}
	writeOtherClasses() // Idle capacity is lent, but excluded from the share.
	held := &heldEgressSink{started: make(chan struct{}), release: make(chan struct{}), n: 7, err: io.ErrUnexpectedEOF}
	defer held.Close()
	done := make(chan error, 1)
	go func() {
		_, err := s.Wrap(ctx, "p1", "page", peer.P1, held).Write(make([]byte, 4096))
		done <- err
	}()
	select {
	case <-held.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Its physical write makes P1 ineligible. Other classes still progress,
	// outside the share window. The P1 grant itself was eligible at dispatch.
	writeOtherClasses()
	for _, sample := range s.Samples() {
		if sample.Class == peer.P1 && (sample.Bytes != 0 || sample.BytesWhileP1Backlogged != 0) {
			t.Fatal("counted an unfinished write", sample)
		}
	}
	held.Close()
	if err := <-done; !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	writeOtherClasses() // Failed P1 must leave no demand behind.
	samples := s.Samples()
	if len(samples) != 4 {
		t.Fatal(samples)
	}
	for _, sample := range samples {
		if sample.Class == peer.P1 {
			if sample.Bytes != 7 || sample.BytesWhileP1Backlogged != 7 || sample.Chunks != 1 || sample.Failures != 1 {
				t.Fatal("partial write must count only sent bytes", sample)
			}
		} else if sample.Bytes != 51 || sample.BytesWhileP1Backlogged != 0 {
			t.Fatal("idle lending changed the backlogged counter", sample)
		}
	}
}

func TestEgressBackloggedCountersUseDispatchBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{})
	if err != nil {
		t.Fatal(err)
	}
	start := func(node string, class peer.Class) (*heldEgressSink, <-chan error) {
		t.Helper()
		sink := &heldEgressSink{started: make(chan struct{}), release: make(chan struct{}), n: 19}
		t.Cleanup(func() { sink.Close() })
		done := make(chan error, 1)
		go func() {
			_, err := s.Wrap(ctx, node, "page", class, sink).Write(make([]byte, 19))
			done <- err
		}()
		select {
		case <-sink.started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return sink, done
	}
	p2, p2Done := start("p2", peer.P2)
	p1, p1Done := start("p1", peer.P1)
	// P2 was dispatched with no P1 demand. Completing it after P1 arrives
	// must not retroactively include that chunk in the backlogged interval.
	p2.Close()
	if err := <-p2Done; err != nil {
		t.Fatal(err)
	}
	p1.Close()
	if err := <-p1Done; err != nil {
		t.Fatal(err)
	}
	for _, sample := range s.Samples() {
		want := uint64(0)
		if sample.Class == peer.P1 {
			want = 19
		}
		if sample.Bytes != 19 || sample.BytesWhileP1Backlogged != want {
			t.Fatal("completion changed dispatch attribution", sample)
		}
	}
}
