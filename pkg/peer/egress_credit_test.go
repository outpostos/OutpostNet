package peer

import (
	"context"
	"io"
	"testing"
	"time"
)

type creditSink struct{}

func (creditSink) Read([]byte) (int, error)    { return 0, io.EOF }
func (creditSink) Write(b []byte) (int, error) { return len(b), nil }
func (creditSink) Close() error                { return nil }

func TestEgressP1SetupCreditSurvivesEmptyReadyQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg, err := (EgressConfig{ChunkBytes: 4096, P1Percent: 30}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	// Step the real arbiter instead of starting run: force its idle pick after
	// each physical write completes, before the next chunk can be enqueued.
	s := &Scheduler{ctx: ctx, cfg: cfg, wake: make(chan struct{}, 1),
		queues: map[egressKey][]*writeJob{}, busy: map[string]*writeJob{},
		queued: map[string]int{}, queuedHighWater: map[string]int{}, stats: map[egressKey]EgressSample{}}
	finish := s.beginMessage("1", P1, 768<<10)
	defer finish(false)
	queue := func(class Class) (<-chan error, context.CancelFunc) {
		t.Helper()
		writeCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		node := string(rune('0' + class))
		go func() {
			w := s.wrap(writeCtx, node, "page", class, creditSink{}, true)
			defer w.Close()
			_, err := w.Write(make([]byte, 4096))
			done <- err
		}()
		for {
			s.mu.Lock()
			ready := false
			for _, j := range s.queues[egressKey{node, class}] {
				ready = ready || j.ctx.Err() == nil
			}
			s.mu.Unlock()
			if ready {
				return done, stop
			}
			select {
			case <-s.wake:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	dispatch := func() Class {
		t.Helper()
		s.mu.Lock()
		defer s.mu.Unlock()
		j := s.pick()
		if j == nil {
			t.Fatal("missing ready chunk")
		}
		s.busy[j.node] = j
		close(j.grant)
		return j.class
	}
	idle := func() {
		t.Helper()
		s.mu.Lock()
		defer s.mu.Unlock()
		// All ready chunks are gone, but the submitted frame persists.
		// Keep its earned eligible-period debt: the LAT3 interleaving.
		if j := s.pick(); j != nil {
			t.Fatal("unexpected ready chunk")
		}
	}
	for range 64 {
		// P0 preempts a ready P1 chunk: genuine eligible-period debt.
		p1Done, stopP1 := queue(P1)
		done, stop := queue(P0)
		dispatch()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		stop()
		stopP1()
		<-p1Done
		idle()
	}
	// P1 becomes ready and spends catch-up credit alongside steady P2.
	// Both compete at every dispatch. Cancel the unselected chunk only
	// after completion; the next dispatch again has both classes ready.
	for range 64 {
		p1Done, stopP1 := queue(P1)
		p2Done, stopP2 := queue(P2)
		selected, other := p1Done, p2Done
		stopOther := stopP2
		if dispatch() == P2 {
			selected, other, stopOther = p2Done, p1Done, stopP1
		}
		if err := <-selected; err != nil {
			t.Fatal(err)
		}
		stopOther()
		<-other
		stopP1()
		stopP2()
	}
	var total, p1 uint64
	for _, v := range s.Samples() {
		total += v.BytesWhileP1Backlogged
		if v.Class == P1 {
			p1 += v.BytesWhileP1Backlogged
		}
	}
	if total != 512<<10 || float64(p1+4096) < .30*float64(total) {
		t.Fatalf("P1 setup credit lost across empty ready queues: P1=%d total=%d", p1, total)
	}
	t.Logf("P1=%d total=%d share=%.4f after forced empty-queue picks", p1, total, float64(p1)/float64(total))
}
