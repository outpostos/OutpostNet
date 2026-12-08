package peer_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

// A lone class must be able to borrow the idle link without accumulating a
// penalty against its guaranteed share when other traffic becomes backlogged.
func TestEgressP1ShareAfterIdleCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 4 << 20, ChunkBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	sink := &chunkSink{}
	if _, err := s.Wrap(ctx, "b", "control", peer.P1, sink).Write(make([]byte, 1<<20)); err != nil {
		t.Fatal(err)
	}
	before := s.Samples()
	var wg sync.WaitGroup
	for _, class := range []peer.Class{peer.P1, peer.P2} {
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); _, _ = s.Wrap(ctx, "b", "pages", class, sink).Write(make([]byte, 8<<20)) }()
		}
	}
	time.Sleep(150 * time.Millisecond)
	var total, p1 uint64
	for _, v := range s.Samples() {
		for _, old := range before {
			if old.Peer == v.Peer && old.Class == v.Class {
				v.BytesWhileP1Backlogged -= old.BytesWhileP1Backlogged
			}
		}
		total += v.BytesWhileP1Backlogged
		if v.Class == peer.P1 {
			p1 += v.BytesWhileP1Backlogged
		}
	}
	cancel()
	wg.Wait()
	if total == 0 || float64(p1+4096) < .30*float64(total) {
		t.Fatalf("P1 lost its 30%% share after borrowing idle capacity: P1=%d total=%d", p1, total)
	}
	t.Logf("P1=%d total=%d share=%.3f", p1, total, float64(p1)/float64(total))
}

// Unlike the short latency probe, this fixture requires every large-page
// producer to complete remote exchanges while both P1 and P2 remain loaded.
func TestEgressBackloggedLargePages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 4 << 20, ChunkBytes: 4096, P0BurstBytes: 4096, P0Sources: []string{"urgent"}})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := peer.Serve(ctx, ln, nil, func(context.Context, peer.Request) ([]byte, error) { return []byte("remote-ack"), nil }, nil)
	defer srv.Close()
	wire := &peer.Client{Egress: s, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}}
	var wg sync.WaitGroup
	var completed [4]atomic.Int64
	loadCtx, stopLoad := context.WithCancel(ctx)
	defer stopLoad()
	for i, class := range []peer.Class{peer.P1, peer.P1, peer.P2, peer.P2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for loadCtx.Err() == nil {
				out, err := wire.Message(loadCtx, "b", "page", class, make([]byte, 768<<10))
				if err != nil {
					if loadCtx.Err() == nil {
						t.Errorf("page producer %d: %v", i, err)
					}
					return
				}
				if string(out) != "remote-ack" {
					t.Errorf("page producer %d missing remote acknowledgement", i)
					return
				}
				completed[i].Add(1)
			}
		}()
	}
	for range 5 {
		start := time.Now()
		out, err := wire.Message(ctx, "b", "urgent", peer.P0, []byte("stop"))
		if err != nil || string(out) != "remote-ack" {
			t.Fatalf("P0: %q %v", out, err)
		}
		if time.Since(start) > 500*time.Millisecond {
			t.Fatal("P0 exceeded 500ms")
		}
		start = time.Now()
		if _, err := wire.Message(ctx, "b", "control", peer.P1, []byte("lease")); err != nil {
			t.Fatal(err)
		}
		if time.Since(start) > time.Second {
			t.Fatal("P1 exceeded 1s")
		}
		time.Sleep(100 * time.Millisecond)
	}
	for {
		all := true
		for i := range completed {
			all = all && completed[i].Load() > 0
		}
		if all {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("large P1/P2 pages did not all finish")
		case <-time.After(10 * time.Millisecond):
		}
	}
	stopLoad()
	wg.Wait()
	var total, p1 uint64
	for _, v := range s.Samples() {
		total += v.BytesWhileP1Backlogged
		if v.Class == peer.P1 {
			p1 += v.BytesWhileP1Backlogged
		}
	}
	if total == 0 || float64(p1+4096) < .3*float64(total) {
		t.Fatalf("P1 share %d/%d", p1, total)
	}
	t.Logf("768KiB remote completions=[%d %d %d %d] P1=%d total=%d", completed[0].Load(), completed[1].Load(), completed[2].Load(), completed[3].Load(), p1, total)
}

func TestEgressEightMiBQueueRejectsWithoutDroppingAcceptedChunks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{ChunkBytes: 64 << 10, QueueBytesPerPeer: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	results := make(chan error, 131)
	w := s.Wrap(ctx, "b", "state", peer.P1, a)
	// One physical write plus 128 queued chunks fit. Further admission fails
	// explicitly; cancellation must release every already accepted caller.
	for range 131 {
		go func() { _, err := w.Write(make([]byte, 64<<10)); results <- err }()
	}
	select {
	case err := <-results:
		if !errors.Is(err, peer.ErrEgressFull) {
			t.Fatalf("queue overflow: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("8MiB cap did not reject admission")
	}
	cancel()
	for range 130 {
		<-results
	}
	for _, v := range s.Samples() {
		if v.Bytes != 0 || v.Messages != 0 {
			t.Fatal("queue admission acknowledged unwritten data", v)
		}
	}
}

// Each reachable peer must progress within its own class. Higher-priority
// traffic to another peer must not repeatedly restart the P2 selection.
func TestEgressP2PeerProgressWithP1OnAnotherPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 524288, ChunkBytes: 4096, P1Percent: 30})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, v := range []struct {
		node  string
		class peer.Class
	}{{"a", peer.P1}, {"b", peer.P2}, {"c", peer.P2}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s.Wrap(ctx, v.node, "page", v.class, &chunkSink{}).Write(make([]byte, 8<<20))
		}()
	}
	start := time.Now()
	_, err = s.Wrap(ctx, "d", "page", peer.P2, &chunkSink{}).Write(make([]byte, 128<<10))
	cancel()
	wg.Wait()
	if err != nil {
		t.Fatalf("P2 peer d did not progress at its share: %v; samples=%+v", err, s.Samples())
	}
	t.Logf("128KiB P2 completed in %s; samples=%+v", time.Since(start), s.Samples())
}

func TestEgressSmallP1ProgressWithP2OnAnotherPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 524288, ChunkBytes: 4096, P1Percent: 30})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, v := range []struct {
		node  string
		class peer.Class
	}{{"a", peer.P2}, {"b", peer.P1}, {"c", peer.P1}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s.Wrap(ctx, v.node, "page", v.class, &chunkSink{}).Write(make([]byte, 8<<20))
		}()
	}
	// Let all competing producers establish their backlog before the control.
	time.Sleep(30 * time.Millisecond)
	start := time.Now()
	_, err = s.Wrap(ctx, "d", "control", peer.P1, &chunkSink{}).Write(make([]byte, 8<<10))
	cancel()
	wg.Wait()
	if err != nil {
		t.Fatalf("small P1 did not complete within 1s: %v; samples=%+v", err, s.Samples())
	}
	t.Logf("8KiB P1 completed in %s; samples=%+v", time.Since(start), s.Samples())
}

// Setup is submitted but ineligible; only ready chunks enter the share window.
func TestEgressP1ShareDuringConnectionPreparation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 1300*time.Millisecond)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 524288, ChunkBytes: 4096, P1Percent: 30})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := peer.Serve(ctx, ln, nil, func(context.Context, peer.Request) ([]byte, error) { return []byte("remote-ack"), nil }, nil)
	defer srv.Close()
	dialing := make(chan struct{}, 2)
	wire := &peer.Client{Egress: s, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		dialing <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}}
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = wire.Message(ctx, "d", "page", peer.P1, make([]byte, 768<<10)) }()
	}
	for range 2 {
		select {
		case <-dialing:
		case <-ctx.Done():
			t.Fatal("P1 did not start dialing")
		}
	}
	for _, node := range []string{"b", "c"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s.Wrap(ctx, node, "page", peer.P2, &chunkSink{}).Write(make([]byte, 8<<20))
		}()
	}
	<-ctx.Done()
	wg.Wait()
	var total, p1 uint64
	for _, v := range s.Samples() {
		total += v.BytesWhileP1Backlogged
		if v.Class == peer.P1 {
			p1 += v.BytesWhileP1Backlogged
		}
	}
	if total == 0 || float64(p1+4096) < .3*float64(total) {
		t.Fatalf("provided P1 lost its share during setup: %d/%d", p1, total)
	}
	t.Logf("P1=%d total=%d share=%.4f with 200ms setup", p1, total, float64(p1)/float64(total))
}

// D8 ruling 4: P3 uses the setup interval without entering P1's eligible
// share window or earning catch-up credit. The eligible window still gets 30%.
func TestEgressP1ShareAfterP3DuringConnectionPreparation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 524288, ChunkBytes: 4096, P1Percent: 30})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := peer.Serve(ctx, ln, nil, func(context.Context, peer.Request) ([]byte, error) { return []byte("remote-ack"), nil }, nil)
	defer srv.Close()
	dialing, ready := make(chan struct{}), make(chan struct{})
	wire := &peer.Client{Egress: s, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		close(dialing)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ready:
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}}
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = wire.Message(ctx, "d", "page", peer.P1, make([]byte, 768<<10))
	}()
	select {
	case <-dialing:
	case <-ctx.Done():
		t.Fatal("P1 did not start dialing")
	}
	setupStart := time.Now()
	if _, err := s.Wrap(ctx, "bulk", "bulk", peer.P3, &chunkSink{}).Write(make([]byte, 256<<10)); err != nil {
		t.Fatal(err)
	}
	setupElapsed := time.Since(setupStart)
	for _, v := range s.Samples() {
		if v.Class == peer.P1 && (v.P1SubmittedIneligible < setupElapsed || v.P1SubmittedIneligibleMax < setupElapsed) {
			t.Fatalf("ongoing setup wait not observed: delay=%s sample=%+v", setupElapsed, v)
		}
		if v.BytesWhileP1Backlogged != 0 {
			t.Fatalf("setup bytes entered eligible window: %+v", v)
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = s.Wrap(ctx, "b", "page", peer.P2, &chunkSink{}).Write(make([]byte, 8<<20))
	}()
	close(ready)
	for {
		var total, p1 uint64
		for _, v := range s.Samples() {
			total += v.BytesWhileP1Backlogged
			if v.Class == peer.P1 {
				p1 += v.BytesWhileP1Backlogged
			}
		}
		if total >= 512<<10 {
			if float64(p1+4096) < .3*float64(total) {
				t.Fatalf("eligible P1 lost share: P1=%d total=%d", p1, total)
			}
			t.Logf("P1=%d total=%d share=%.4f after 256KiB P3 during setup; setup_delay=%s samples=%+v", p1, total, float64(p1)/float64(total), setupElapsed, s.Samples())
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

func TestEgressFailedPreparationDoesNotBankCredit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 524288, ChunkBytes: 4096, P1Percent: 30})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = s.Wrap(ctx, "b", "page", peer.P2, &chunkSink{}).Write(make([]byte, 8<<20))
	}()
	wire := &peer.Client{Egress: s, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
			return nil, errors.New("fixture dial failure")
		}
	}}
	if _, err := wire.Message(ctx, "d", "page", peer.P1, make([]byte, 768<<10)); err == nil {
		t.Fatal("failed preparation was acknowledged")
	}
	before := s.Samples()
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = s.Wrap(ctx, "d", "page", peer.P1, &chunkSink{}).Write(make([]byte, 8<<20))
	}()
	time.Sleep(150 * time.Millisecond)
	var total, p1 uint64
	for _, v := range s.Samples() {
		for _, old := range before {
			if old.Peer == v.Peer && old.Class == v.Class {
				v.Bytes -= old.Bytes
			}
		}
		total += v.Bytes
		if v.Class == peer.P1 {
			p1 += v.Bytes
		}
	}
	cancel()
	wg.Wait()
	if float64(p1) > .3*float64(total)+8192 {
		t.Fatalf("failed request banked a future P1 burst: %d/%d", p1, total)
	}
	t.Logf("after failed preparation P1=%d total=%d", p1, total)
}
