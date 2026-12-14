package peer

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"
)

type pruneSink struct{}

func (pruneSink) Read([]byte) (int, error)    { return 0, io.EOF }
func (pruneSink) Write(b []byte) (int, error) { return len(b), nil }
func (pruneSink) Close() error                { return nil }

// mapSizes snapshots the peer-keyed map lengths that RemovePeer must clear.
func (s *Scheduler) mapSizes() (queues, busy, queued, highWater, stats, services, clocks, waits int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.queues), len(s.busy), len(s.queued), len(s.queuedHighWater),
		len(s.stats), len(s.services), len(s.p2Clocks), len(s.p1Waits)
}

func (s *Scheduler) requireEmpty(t *testing.T, cycle int) {
	t.Helper()
	q, b, qd, hw, st, sv, pc, pw := s.mapSizes()
	if q+b+qd+hw+st+sv+pc+pw != 0 {
		t.Fatalf("cycle %d: maps retained state; queues=%d busy=%d queued=%d highWater=%d stats=%d services=%d p2Clocks=%d p1Waits=%d",
			cycle, q, b, qd, hw, st, sv, pc, pw)
	}
}

// Repeated peer/service join-leave must not grow the scheduler's peer-keyed
// maps. Each cycle writes a chunk for a distinct peer/service, then removes the
// peer; after RemovePeer every map is empty, so a long-lived process that sees
// many transient peers and provisioned services stays bounded.
func TestSchedulerRemovePeerBoundsMaps(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := NewScheduler(ctx, EgressConfig{})
	if err != nil {
		t.Fatal(err)
	}
	classes := []Class{P1, P2, P3}
	for i := 0; i < 100; i++ {
		node := fmt.Sprintf("peer-%03d", i)
		service := fmt.Sprintf("svc-%d", i%7)
		w := s.Wrap(ctx, node, service, classes[i%len(classes)], pruneSink{})
		if _, err := w.Write([]byte("payload")); err != nil {
			t.Fatalf("cycle %d: write: %v", i, err)
		}
		w.Close()
		s.RemovePeer(node)
		s.requireEmpty(t, i)
	}
}

// Removing one peer must not disturb a peer that is still present, and removing
// the present peer afterwards must clear it too.
func TestSchedulerRemovePeerIsolatesLivePeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := NewScheduler(ctx, EgressConfig{})
	if err != nil {
		t.Fatal(err)
	}
	w := s.Wrap(ctx, "resident", "svc", P2, pruneSink{})
	if _, err := w.Write([]byte("payload")); err != nil {
		t.Fatal(err)
	}
	w.Close()

	s.RemovePeer("unrelated")
	if _, _, _, hw, st, sv, _, _ := s.mapSizes(); st == 0 || sv == 0 || hw == 0 {
		t.Fatalf("unrelated RemovePeer disturbed live peer: highWater=%d stats=%d services=%d", hw, st, sv)
	}

	s.RemovePeer("resident")
	s.requireEmpty(t, -1)
}
