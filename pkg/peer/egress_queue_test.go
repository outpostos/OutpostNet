package peer_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

func TestEgressQueueHighWaterRetainsDrainedPeakAndResets(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{})
	if err != nil {
		t.Fatal(err)
	}
	w := s.Wrap(ctx, "b", "data", peer.P2, &chunkSink{})
	defer w.Close()
	for _, size := range []int{73, 11} {
		if _, err := w.Write(make([]byte, size)); err != nil {
			t.Fatal(err)
		}
	}
	// Both writes drained before the first sample; polling current depth alone
	// would lose the 73-byte peak.
	first := s.Samples()
	if len(first) != 1 || first[0].QueuedBytes != 0 || first[0].QueuedBytesHighWater != 73 {
		t.Fatalf("drained peak: %+v", first)
	}
	if next := s.Samples(); next[0].QueuedBytesHighWater != 0 || next[0].Bytes != 84 {
		t.Fatalf("sample must reset peak, preserving cumulative bytes: %+v", next)
	}
	if _, err := w.Write(make([]byte, 7)); err != nil {
		t.Fatal(err)
	}
	if next := s.Samples(); next[0].QueuedBytesHighWater != 7 {
		t.Fatalf("new window retained an old peak: %+v", next)
	}
	fresh, err := peer.NewScheduler(ctx, peer.EgressConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if got := fresh.Samples(); len(got) != 0 {
		t.Fatalf("new scheduler retained old queue metrics: %+v", got)
	}
}

func TestEgressQueueGaugesAggregateClassesAndIsolatePeers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{ChunkBytes: 300, QueueBytesPerPeer: 300})
	if err != nil {
		t.Fatal(err)
	}
	blockedCtx, stop := context.WithCancel(ctx)
	defer stop()
	a, b := net.Pipe()
	defer b.Close()
	w := s.Wrap(blockedCtx, "blocked", "bulk", peer.P3, a)
	defer w.Close()
	done := make(chan error, 3)
	go func() { _, err := w.Write(make([]byte, 32)); done <- err }()
	// Reading one byte proves the first chunk was granted. The physical write
	// remains blocked on its other 31 bytes and must not count as queued.
	if _, err := io.ReadFull(b, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if got := queueSample(t, s, "blocked"); got.QueuedBytes != 0 {
		t.Fatalf("granted write counted as queued: %+v", got)
	}
	for i, class := range []peer.Class{peer.P1, peer.P2} {
		queued := s.Wrap(blockedCtx, "blocked", "data", class, &chunkSink{})
		defer queued.Close()
		size := (i + 1) * 100
		go func() { _, err := queued.Write(make([]byte, size)); done <- err }()
	}
	waitForQueue(t, ctx, s, "blocked", 300)
	// Every class row contains the same peer total, including classes that
	// have never completed a write. A sample with a live queue retains it as
	// the next window's baseline.
	classes := map[peer.Class]bool{}
	for _, sample := range s.Samples() {
		classes[sample.Class] = true
		if sample.QueuedBytes != 300 || sample.QueuedBytesHighWater != 300 {
			t.Fatalf("mixed-class queue: %+v", sample)
		}
	}
	if len(classes) != 3 {
		t.Fatalf("pending classes missing before their first completed write: %v", classes)
	}
	overflow := s.Wrap(ctx, "blocked", "data", peer.P2, &chunkSink{})
	defer overflow.Close()
	if _, err := overflow.Write(make([]byte, 17)); !errors.Is(err, peer.ErrEgressFull) {
		t.Fatalf("quota rejection: %v", err)
	}
	if got := queueSample(t, s, "blocked"); got.QueuedBytes != 300 || got.QueuedBytesHighWater != 300 {
		t.Fatalf("rejected bytes changed queue gauges: %+v", got)
	}
	live := s.Wrap(ctx, "live", "control", peer.P1, &chunkSink{})
	defer live.Close()
	if _, err := live.Write(make([]byte, 7)); err != nil {
		t.Fatal(err)
	}
	samples := s.Samples()
	for _, sample := range samples {
		if sample.Peer == "live" && (sample.QueuedBytes != 0 || sample.QueuedBytesHighWater != 7) {
			t.Fatalf("live peer inherited blocked peer's queue: %+v", sample)
		}
		if sample.Peer == "blocked" && sample.QueuedBytes != 300 {
			t.Fatalf("live peer changed blocked peer's queue: %+v", sample)
		}
	}
	stop()
	for range 3 {
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("cancelled write succeeded")
			}
		case <-ctx.Done():
			t.Fatal("cancelled writers did not exit")
		}
	}
	waitForQueue(t, ctx, s, "blocked", 0)
	if got := queueSample(t, s, "blocked"); got.QueuedBytesHighWater != 0 {
		t.Fatalf("cancelled queue retained peak after reset: %+v", got)
	}
}

func queueSample(t *testing.T, s *peer.Scheduler, node string) peer.EgressSample {
	t.Helper()
	for _, sample := range s.Samples() {
		if sample.Peer == node {
			return sample
		}
	}
	t.Fatalf("missing queue sample for %s", node)
	return peer.EgressSample{}
}

func waitForQueue(t *testing.T, ctx context.Context, s *peer.Scheduler, node string, want uint64) {
	t.Helper()
	for {
		if queueSample(t, s, node).QueuedBytes == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("queue for %s did not reach %d bytes", node, want)
		case <-time.After(time.Millisecond):
		}
	}
}
