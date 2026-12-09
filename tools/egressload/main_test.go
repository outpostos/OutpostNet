package main

import (
	"context"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

func TestShareGateUsesBackloggedDeltasAndOneChunk(t *testing.T) {
	before := []peer.EgressSample{{Peer: "a", Class: peer.P1, BytesWhileP1Backlogged: 100000}}
	for _, tc := range []struct {
		name  string
		p1    uint64
		other uint64
		ok    bool
	}{
		{"at 30 percent", 30000, 70000, true},
		{"one chunk allowance", 30000 - 4096, 70000 + 4096, true},
		{"below allowance", 30000 - 4097, 70000 + 4097, false},
		{"no backlog", 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			after := []peer.EgressSample{
				{Peer: "a", Class: peer.P1, Bytes: 130000, BytesWhileP1Backlogged: 100000 + tc.p1},
				{Peer: "b", Class: peer.P0, Bytes: 1 << 20, BytesWhileP1Backlogged: tc.other},
				{Peer: "c", Class: peer.P2, Bytes: 1 << 20},
			}
			var row map[string]any
			err := checkShare(before, after, func(v any) { row = v.(map[string]any) })
			if (err == nil) != tc.ok || row["ok"] != tc.ok || row["p1_backlogged_bytes"] != tc.p1 || row["total_backlogged_bytes"] != tc.p1+tc.other {
				t.Fatalf("row=%v error=%v", row, err)
			}
		})
	}
}

type delayedWindowContext struct {
	context.Context
	end time.Time
}

func (c delayedWindowContext) Deadline() (time.Time, bool) { return c.end, true }

// A socket deadline can fire before the context timer goroutine publishes Err.
// This is a window cancellation only at the actual measurement deadline;
// an earlier 30s exchange failure must remain a failed sample.
func TestWindowCancellationBeforeContextTimerRuns(t *testing.T) {
	end := time.Unix(100, 0)
	ctx := delayedWindowContext{context.Background(), end}
	if windowCancelled(ctx, end.Add(-time.Nanosecond)) {
		t.Fatal("excluded failure before the measurement deadline")
	}
	if !windowCancelled(ctx, end) {
		t.Fatal("socket timeout at measurement deadline counted as failed completed call")
	}
}
