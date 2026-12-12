package peer_test

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

func serviceSample(t *testing.T, s *peer.Scheduler, node string, class peer.Class, service string) peer.EgressServiceSample {
	t.Helper()
	for _, row := range s.Samples() {
		if row.Peer == node && row.Class == class {
			for _, sample := range row.Services {
				if sample.Service == service {
					return sample
				}
			}
		}
	}
	t.Fatalf("missing service %s/%v/%s", node, class, service)
	return peer.EgressServiceSample{}
}

func TestEgressServiceEligibleBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 100, ChunkBytes: 100})
		if err != nil {
			t.Fatal(err)
		}
		// A grant reserves one second of serialization time. The following chunk
		// is sendable during that second, then becomes ineligible during physical IO.
		lead := s.Wrap(ctx, "other", "lead", peer.P2, &chunkSink{})
		defer lead.Close()
		if _, err := lead.Write(make([]byte, 100)); err != nil {
			t.Fatal(err)
		}
		held := &heldEgressSink{started: make(chan struct{}), release: make(chan struct{}), n: 7, err: io.ErrUnexpectedEOF}
		w := s.Wrap(ctx, "destination", "mesh.state", peer.P2, held)
		defer w.Close()
		done := make(chan error, 1)
		go func() { _, err := w.Write(make([]byte, 100)); done <- err }()
		synctest.Wait()
		time.Sleep(250 * time.Millisecond)
		first := serviceSample(t, s, "destination", peer.P2, "mesh.state")
		if first.EligibleBacklog != 250*time.Millisecond || first.BytesWhileEligible != 0 {
			t.Fatal(first)
		}
		time.Sleep(750 * time.Millisecond)
		synctest.Wait()
		select {
		case <-held.started:
		default:
			t.Fatal("chunk was not granted")
		}
		waitingCtx, stopWaiting := context.WithCancel(ctx)
		waiting := s.Wrap(waitingCtx, "destination", "waiting", peer.P3, &chunkSink{})
		defer waiting.Close()
		waitingDone := make(chan struct{})
		go func() { waiting.Write(make([]byte, 10)); close(waitingDone) }()
		synctest.Wait()
		time.Sleep(5 * time.Second)
		if row := serviceSample(t, s, "destination", peer.P3, "waiting"); row.EligibleBacklog != 0 || row.BytesWhileEligible != 0 {
			t.Fatal("queued service on busy peer counted as eligible", row)
		}
		stopWaiting()
		<-waitingDone
		busy := serviceSample(t, s, "destination", peer.P2, "mesh.state")
		if busy.EligibleBacklog != time.Second || busy.BytesWhileEligible != 0 {
			t.Fatal("busy writer counted as eligible", busy)
		}
		held.Close()
		if err := <-done; err != io.ErrUnexpectedEOF {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		final := serviceSample(t, s, "destination", peer.P2, "mesh.state")
		if final.EligibleBacklog != time.Second || final.BytesWhileEligible != 7 {
			t.Fatal("idle time or failed-write bytes miscounted", final)
		}
		fresh, err := peer.NewScheduler(ctx, peer.EgressConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if len(fresh.Samples()) != 0 {
			t.Fatal("restart retained counters")
		}
	})
}

// Reproduce 4i's older mesh.state frames on other peers while node3 also
// carries page producers. Real Client framing retains first-ready FIFO.
func TestEgressServiceFairShareAcrossPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 4096, ChunkBytes: 256})
		if err != nil {
			t.Fatal(err)
		}
		wire := &peer.Client{Egress: s, Dial: func(context.Context, string) (net.Conn, error) {
			a, b := net.Pipe()
			go func() { defer b.Close(); io.Copy(io.Discard, b) }()
			return a, nil
		}}
		start := func(node, service string, size int) {
			go func() { wire.Message(ctx, node, service, peer.P2, make([]byte, size)) }()
			synctest.Wait()
		}
		start("node4", "mesh.state", 64<<10)
		start("node0", "mesh.state", 64<<10)
		start("node3", "mesh.state", 64<<10)
		start("node3", "range.priority", 64<<10)
		start("node3", "range.delivery", 64<<10)
		time.Sleep(20 * time.Second)
		synctest.Wait()
		row := serviceSample(t, s, "node3", peer.P2, "mesh.state")
		var pool uint64
		for _, sample := range s.Samples() {
			if sample.Peer == "node3" && sample.Class == peer.P2 {
				pool += sample.Bytes
			}
		}
		// All three services remain backlogged for this peer throughout the
		// window. Require >=50% of its P2 fair share, with one byte quantum
		// for packetization, independently of traffic to the other peers.
		t.Logf("service_bytes=%d peer_P2_bytes=%d eligible=%v fair_share=%d minimum=%d", row.BytesWhileEligible, pool, row.EligibleBacklog, pool/3, pool/6)
		if row.EligibleBacklog < 19*time.Second || pool == 0 || (row.BytesWhileEligible+256)*6 < pool {
			t.Fatalf("node3 replication starved: service=%+v peer_P2_bytes=%d minimum=%d", row, pool, pool/6)
		}
	})
}

func TestEgressServiceBacklogUnionCancellationAndIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: 100, ChunkBytes: 100, QueueBytesPerPeer: 400})
		if err != nil {
			t.Fatal(err)
		}
		lead := s.Wrap(ctx, "lead", "lead", peer.P2, &chunkSink{})
		defer lead.Close()
		if _, err := lead.Write(make([]byte, 100)); err != nil {
			t.Fatal(err)
		}
		start := func(node, service string, class peer.Class) context.CancelFunc {
			c, stop := context.WithCancel(ctx)
			w := s.Wrap(c, node, service, class, &chunkSink{})
			go func() { defer w.Close(); w.Write(make([]byte, 100)) }()
			synctest.Wait()
			return stop
		}
		first := start("a", "same", peer.P2)
		second := start("a", "same", peer.P2)
		start("a", "different", peer.P2)
		start("b", "same", peer.P2)
		start("a", "same", peer.P1)
		time.Sleep(250 * time.Millisecond)
		if row := serviceSample(t, s, "a", peer.P2, "same"); row.EligibleBacklog != 250*time.Millisecond {
			t.Fatal("overlapping frames must count union time", row)
		}
		first()
		synctest.Wait()
		time.Sleep(250 * time.Millisecond)
		if row := serviceSample(t, s, "a", peer.P2, "same"); row.EligibleBacklog != 500*time.Millisecond {
			t.Fatal(row)
		}
		second()
		synctest.Wait()
		time.Sleep(250 * time.Millisecond)
		if row := serviceSample(t, s, "a", peer.P2, "same"); row.EligibleBacklog != 500*time.Millisecond {
			t.Fatal("cancelled queue retained demand", row)
		}
		for _, k := range []struct {
			node, service string
			class         peer.Class
		}{{"a", "different", peer.P2}, {"b", "same", peer.P2}, {"a", "same", peer.P1}} {
			if row := serviceSample(t, s, k.node, k.class, k.service); row.EligibleBacklog != 750*time.Millisecond {
				t.Fatal("counter identity collision", k, row)
			}
		}
		cancel()
		synctest.Wait()
		time.Sleep(time.Second)
		if row := serviceSample(t, s, "b", peer.P2, "same"); row.EligibleBacklog != 750*time.Millisecond {
			t.Fatal("shutdown retained demand", row)
		}
	})
}
