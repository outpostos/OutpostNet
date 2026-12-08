package peer

import (
	"context"
	"testing"
	"time"
)

// The idle-reset fixture separately protects genuine eligible-period debt.
// Setup itself must earn none, even when lower classes keep making progress.
func TestEgressP1SetupDoesNotEarnCredit(t *testing.T) {
	ctx := context.Background()
	cfg, err := (EgressConfig{ChunkBytes: 4096}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	s := &Scheduler{ctx: ctx, cfg: cfg, wake: make(chan struct{}, 1),
		queues: map[egressKey][]*writeJob{}, busy: map[string]*writeJob{},
		queued: map[string]int{}, queuedHighWater: map[string]int{}, stats: map[egressKey]EgressSample{}}
	finish := s.beginMessage("p1", P1, 768<<10)
	for i := range 64 {
		class := P2
		if i%2 == 0 {
			class = P3
		}
		j := &writeJob{ctx: ctx, node: "lower", class: class, size: 4096}
		if err := s.enqueue(j); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		picked := s.pick()
		if picked != j || j.p1Backlogged || s.p1 != 0 {
			t.Fatalf("setup earned share credit: job=%+v credit=%f", picked, s.p1)
		}
		s.mu.Unlock()
	}
	finish(false)
}

func TestEgressP1IneligibleWaitCountsUnionAndClosesEpisodes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, err := NewScheduler(ctx, EgressConfig{})
	if err != nil {
		t.Fatal(err)
	}
	finishA := s.beginMessage("p1", P1, 1024)
	finishB := s.beginMessage("p1", P1, 1024)
	time.Sleep(10 * time.Millisecond)
	first := s.Samples()[0]
	if first.P1SubmittedIneligible < 10*time.Millisecond || first.P1SubmittedIneligible != first.P1SubmittedIneligibleMax {
		t.Fatalf("overlapping submissions must count once, including ongoing setup: %+v", first)
	}
	finishA(false)
	finishB(false)
	closed := s.Samples()[0]
	time.Sleep(time.Millisecond)
	if next := s.Samples()[0]; next.P1SubmittedIneligible != closed.P1SubmittedIneligible {
		t.Fatal("failed setup left a running wait episode", next)
	}
	finishC := s.beginMessage("p1", P1, 1024)
	time.Sleep(time.Millisecond)
	finishC(false)
	last := s.Samples()[0]
	if last.P1SubmittedIneligible <= closed.P1SubmittedIneligible || last.P1SubmittedIneligibleMax < closed.P1SubmittedIneligibleMax || last.P1SubmittedIneligibleMax > last.P1SubmittedIneligible {
		t.Fatalf("cumulative/max episode accounting: first=%+v last=%+v", closed, last)
	}
}
