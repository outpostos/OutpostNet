package peer_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

// A stalled physical writer must not occupy another peer's scheduling queue.
func TestEgressStalledPeerDoesNotBlockReachablePeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 1 << 20, ChunkBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	dead := s.Wrap(ctx, "unreachable", "state", peer.P2, a)
	done := make(chan struct{})
	go func() { defer close(done); _, _ = dead.Write(bytes.Repeat([]byte("x"), 768<<10)) }()
	// Give the first write a chance to block on the unread pipe.
	time.Sleep(20 * time.Millisecond)
	x, y := net.Pipe()
	defer x.Close()
	defer y.Close()
	live := s.Wrap(ctx, "reachable", "delivery", peer.P1, x)
	go func() { _, _ = io.Copy(io.Discard, y) }()
	start := time.Now()
	if _, err = live.Write([]byte("control")); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("reachable peer was blocked")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown left write blocked")
	}
}

func TestEgressRejectsInvalidBudgets(t *testing.T) {
	for _, cfg := range []peer.EgressConfig{{BytesPerSecond: -1}, {ChunkBytes: 65537}, {P1Percent: 100}, {BytesPerSecond: 100, P0BytesPerSecond: 71}, {ChunkBytes: 4096, QueueBytesPerPeer: 1024}, {ServiceClasses: map[string]peer.Class{"bulk": peer.P0}}} {
		if _, err := peer.NewScheduler(context.Background(), cfg); err == nil {
			t.Fatalf("accepted invalid budget %+v", cfg)
		}
	}
}

func TestEgressCancellationReleasesSamePeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, _ := peer.NewScheduler(ctx, peer.EgressConfig{})
	blockedCtx, stop := context.WithCancel(ctx)
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	w := s.Wrap(blockedCtx, "b", "data", peer.P2, a)
	done := make(chan struct{})
	go func() { defer close(done); _, _ = w.Write(make([]byte, 768<<10)) }()
	time.Sleep(10 * time.Millisecond)
	stop()
	<-done
	sink := &chunkSink{}
	if _, err := s.Wrap(ctx, "b", "control", peer.P1, sink).Write([]byte("resume")); err != nil {
		t.Fatal(err)
	}
}

func TestEgressQueueQuotaFailsWithoutAcknowledging(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{ChunkBytes: 1024, QueueBytesPerPeer: 1024})
	if err != nil {
		t.Fatal(err)
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	w := s.Wrap(ctx, "b", "state", peer.P2, a)
	results := make(chan error, 3)
	go func() { _, err := w.Write(make([]byte, 1024)); results <- err }()
	time.Sleep(20 * time.Millisecond)
	for i := 0; i < 2; i++ {
		go func() { _, err := w.Write(make([]byte, 1024)); results <- err }()
	}
	select {
	case err := <-results:
		if !errors.Is(err, peer.ErrEgressFull) {
			t.Fatalf("quota result %v", err)
		}
	case <-ctx.Done():
		t.Fatal("queue overflow did not fail")
	}
	cancel()
	<-results
	<-results
	for _, sample := range s.Samples() {
		if sample.Messages != 0 || sample.Bytes != 0 {
			t.Fatal("unwritten work counted as sent", sample)
		}
	}
}

func TestEgressP0AllowlistAndBurst(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, _ := peer.NewScheduler(ctx, peer.EgressConfig{P0Sources: []string{"urgent"}, P0BurstBytes: 128})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	classes := make(chan peer.Class, 3)
	srv := peer.Serve(ctx, ln, nil, func(_ context.Context, r peer.Request) ([]byte, error) { classes <- r.Class; return nil, nil }, nil)
	defer srv.Close()
	wire := &peer.Client{Egress: s, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}}
	for _, service := range []string{"ordinary", "urgent", "urgent"} {
		if _, err := wire.Message(ctx, "b", service, peer.P0, []byte("command")); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range []peer.Class{peer.P1, peer.P0, peer.P1} {
		if got := <-classes; got != want {
			t.Fatalf("call %d class=%d want=%d", i, got, want)
		}
	}
}

type chunkSink struct{ largest atomic.Int64 }

func (*chunkSink) Read([]byte) (int, error) { return 0, io.EOF }
func (*chunkSink) Close() error             { return nil }
func (s *chunkSink) Write(b []byte) (int, error) {
	for old := s.largest.Load(); int64(len(b)) > old; old = s.largest.Load() {
		if s.largest.CompareAndSwap(old, int64(len(b))) {
			break
		}
	}
	return len(b), nil
}

func TestEgressChunkLimitAndLowClassWeights(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, _ := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 4 << 20, ChunkBytes: 4096})
	sink := &chunkSink{}
	var wg sync.WaitGroup
	for _, class := range []peer.Class{peer.P2, peer.P3} {
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w := s.Wrap(ctx, "b", "data", class, sink)
				_, _ = w.Write(make([]byte, 8<<20))
				_ = w.Close()
			}()
		}
	}
	time.Sleep(400 * time.Millisecond)
	var p2, p3 uint64
	for _, v := range s.Samples() {
		if v.Class == peer.P2 {
			p2 = v.Bytes
		}
		if v.Class == peer.P3 {
			p3 = v.Bytes
		}
	}
	if p3 == 0 || float64(p2)/float64(p3) < 2.7 || float64(p2)/float64(p3) > 3.3 {
		t.Fatalf("weights P2=%d P3=%d", p2, p3)
	}
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := s.Wrap(ctx, "b", "control", peer.P1, sink)
			_, _ = w.Write(make([]byte, 8<<20))
			_ = w.Close()
		}()
	}
	time.Sleep(50 * time.Millisecond)
	p3before := uint64(0)
	for _, v := range s.Samples() {
		if v.Class == peer.P3 {
			p3before = v.Bytes
		}
	}
	time.Sleep(150 * time.Millisecond)
	for _, v := range s.Samples() {
		if v.Class == peer.P3 && v.Bytes > p3before+8192 {
			t.Fatalf("P3 continued under control congestion: %d bytes", v.Bytes-p3before)
		}
	}
	if sink.largest.Load() > 4096 {
		t.Fatal("write exceeded non-preemptible chunk")
	}
	cancel()
	wg.Wait()
}

func TestEgressUnreachablePeerPreservesThroughput(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 1 << 20, ChunkBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	go func() { _, _ = io.Copy(io.Discard, b) }()
	w := s.Wrap(ctx, "reachable", "replication", peer.P2, a)
	liveDone := make(chan struct{})
	go func() { defer close(liveDone); _, _ = w.Write(make([]byte, 16<<20)) }()
	count := func() uint64 {
		for _, v := range s.Samples() {
			if v.Peer == "reachable" {
				return v.Bytes
			}
		}
		return 0
	}
	time.Sleep(100 * time.Millisecond)
	start := count()
	time.Sleep(600 * time.Millisecond)
	baseline := count() - start
	x, y := net.Pipe()
	defer x.Close()
	defer y.Close()
	dead := s.Wrap(ctx, "unreachable", "delivery", peer.P1, x)
	deadDone := make(chan struct{})
	go func() { defer close(deadDone); _, _ = dead.Write(make([]byte, 768<<10)) }()
	start = count()
	time.Sleep(600 * time.Millisecond)
	withDead := count() - start
	if float64(withDead) < .85*float64(baseline) {
		t.Fatalf("unreachable peer reduced throughput: baseline=%d with_dead=%d", baseline, withDead)
	}
	t.Logf("600ms baseline=%d bytes with_unreachable=%d bytes ratio=%.3f", baseline, withDead, float64(withDead)/float64(baseline))
	cancel()
	<-liveDone
	<-deadDone
}

func TestEgressConstrainedMessagesAndTunnel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	// 4 Mbit/s, 4 KiB non-preemptible chunks, 4 KiB P0 burst.
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 512 << 10, ChunkBytes: 4096, P0BurstBytes: 4096, P0Sources: []string{"urgent"}})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := peer.Serve(ctx, ln, nil, func(context.Context, peer.Request) ([]byte, error) { return []byte("remote-ack"), nil }, func(context.Context, peer.Request) (io.ReadWriteCloser, error) {
		a, b := net.Pipe()
		go func() { defer b.Close(); _, _ = io.Copy(io.Discard, b) }()
		return a, nil
	})
	defer srv.Close()
	wire := &peer.Client{Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}, Egress: s}
	var wg sync.WaitGroup
	for _, service := range []string{"replication", "delivery"} {
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for ctx.Err() == nil {
					_, _ = wire.Message(ctx, "b", service, peer.P2, make([]byte, 768<<10))
				}
			}()
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		stream, err := wire.OpenStream(ctx, "b", "tunnel", peer.P3)
		if err != nil {
			return
		}
		defer stream.Close()
		_, _ = stream.Write(make([]byte, 8<<20))
	}()
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				_, _ = wire.Message(ctx, "b", "control", peer.P1, make([]byte, 16<<10))
			}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	out, err := wire.Message(ctx, "b", "urgent", peer.P0, []byte("stop"))
	if err != nil || string(out) != "remote-ack" {
		t.Fatalf("urgent response %q: %v", out, err)
	}
	p0wait := time.Since(start)
	// One current chunk plus capped admitted P0 bytes plus local harness margin.
	if p0wait > 500*time.Millisecond {
		t.Fatalf("P0 wait %s", p0wait)
	}
	start = time.Now()
	if _, err = wire.Message(ctx, "b", "control", peer.P1, []byte("lease")); err != nil {
		t.Fatal(err)
	}
	p1wait := time.Since(start)
	if p1wait > time.Second {
		t.Fatalf("P1 wait %s", p1wait)
	}
	time.Sleep(time.Second)
	var total, p1 uint64
	for _, v := range s.Samples() {
		total += v.BytesWhileP1Backlogged
		if v.Class == peer.P1 {
			p1 += v.BytesWhileP1Backlogged
		}
	}
	if total == 0 || float64(p1+4096) < float64(total)*0.30 {
		t.Fatalf("P1 got %d/%d bytes; below 30%% less one-chunk error", p1, total)
	}
	t.Logf("capacity=524288 B/s chunk=4096 P0_burst=4096 P0_wait=%s P1_wait=%s P1_bytes=%d total_bytes=%d", p0wait, p1wait, p1, total)
	cancel()
	wg.Wait()
}
