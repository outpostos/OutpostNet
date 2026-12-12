// egressload supplies continuously backlogged opaque peer traffic for ADR-0010
// criterion 1. Remote acknowledgements and completions are emitted as JSONL;
// agent observations, real product traffic and the Range referee judge the run.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	mode := flag.String("mode", "load", "load, serve, or local")
	socket := flag.String("socket", "", "agent socket for load; protected callback socket for serve")
	node := flag.String("node", "", "authenticated destination node ID")
	service := flag.String("service", "range.priority", "provisioned opaque callback service")
	duration := flag.Duration("duration", 45*time.Second, "measurement duration")
	workers := flag.Int("page-workers", 2, "continuously backlogged producers per P1/P2 class")
	capacity := flag.Int64("capacity", 524288, "local mode egress budget, bytes/s")
	flag.Parse()
	if *duration <= 0 || *workers < 1 {
		return errors.New("positive duration and page-workers required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var lock sync.Mutex
	log := func(v any) { lock.Lock(); defer lock.Unlock(); _ = json.NewEncoder(os.Stdout).Encode(v) }
	handler := func(_ context.Context, r peer.Request) ([]byte, error) {
		if r.Source == "" {
			return nil, errors.New("authenticated callback source required")
		}
		log(map[string]any{"kind": "request", "time": time.Now().UnixMilli(), "class": r.Class, "bytes": len(r.Data)})
		return []byte("remote-ack"), nil
	}
	stream := func(_ context.Context, r peer.Request) (io.ReadWriteCloser, error) {
		if r.Source == "" {
			return nil, errors.New("authenticated callback source required")
		}
		a, b := net.Pipe()
		var received atomic.Int64
		done := make(chan struct{})
		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-done:
					return
				case <-ticker.C:
					log(map[string]any{"kind": "stream-progress", "time": time.Now().UnixMilli(), "received_bytes": received.Load()})
				}
			}
		}()
		go func() {
			defer b.Close()
			defer close(done)
			var block [16 << 10]byte
			var err error
			for err == nil {
				var n int
				n, err = b.Read(block[:])
				received.Add(int64(n))
			}
			log(map[string]any{"kind": "stream-received", "bytes": received.Load(), "ok": err == io.EOF})
		}()
		return a, nil
	}
	var client *peer.Client
	var scheduler *peer.Scheduler
	switch *mode {
	case "serve":
		if *socket == "" {
			return errors.New("callback socket required")
		}
		server, err := peer.ListenUnix(ctx, *socket, handler, stream)
		if err != nil {
			return err
		}
		defer server.Close()
		<-ctx.Done()
		return nil
	case "load":
		if *socket == "" || *node == "" {
			return errors.New("agent socket and destination node required")
		}
		client = peer.NewSocketClient(*socket)
	case "local":
		*node = "fixture"
		sched, err := peer.NewScheduler(ctx, peer.EgressConfig{BytesPerSecond: *capacity, ChunkBytes: 4096, P0BurstBytes: 4096, P0Sources: []string{*service}})
		if err != nil {
			return err
		}
		scheduler = sched
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		// Explicit test identity on loopback only; VM mode uses agent authentication.
		server := peer.Serve(ctx, ln, func(context.Context, net.Conn) (string, error) { return "fixture-source", nil }, handler, stream)
		defer server.Close()
		client = &peer.Client{Egress: sched, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
		}}
		defer func() { log(map[string]any{"kind": "egress-samples", "samples": sched.Samples()}) }()
	default:
		return errors.New("mode must be load, serve or local")
	}
	loadCtx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()
	var wg sync.WaitGroup
	producer := func(kind string, class peer.Class, size int, interval time.Duration) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			payload := make([]byte, size)
			completed := 0
			defer func() {
				log(map[string]any{"kind": "producer-summary", "producer": kind, "class": class, "completed": completed})
			}()
			for loadCtx.Err() == nil {
				started := time.Now()
				out, err := client.Message(loadCtx, *node, *service, class, payload)
				if windowCancelled(loadCtx, time.Now()) {
					log(map[string]any{"kind": "window-cancelled", "producer": kind, "requested_class": class, "started": float64(started.UnixNano()) / 1e9, "seconds": time.Since(started).Seconds(), "error": fmt.Sprint(err)})
					return
				}
				ok := err == nil && string(out) == "remote-ack"
				row := map[string]any{"kind": kind, "requested_class": class, "payload_bytes": size, "started": float64(started.UnixNano()) / 1e9, "completed": float64(time.Now().UnixNano()) / 1e9, "seconds": time.Since(started).Seconds(), "ok": ok}
				if err != nil {
					row["error"] = err.Error()
				}
				log(row)
				if !ok {
					return
				}
				completed++
				if interval > 0 {
					select {
					case <-loadCtx.Done():
						return
					case <-time.After(interval):
					}
				}
			}
		}()
	}
	// Start bulk first so its opening and received bytes are proved before P1
	// continuously queues; congestion then pauses P3 as specified by ADR-0010.
	wg.Add(1)
	opened := make(chan struct{})
	go func() {
		defer wg.Done()
		stream, err := client.OpenStream(loadCtx, *node, *service, peer.P3)
		close(opened)
		if err != nil {
			log(map[string]any{"kind": "tunnel-open", "ok": false, "error": err.Error()})
			return
		}
		defer stream.Close()
		log(map[string]any{"kind": "tunnel-open", "ok": true, "time": float64(time.Now().UnixNano()) / 1e9})
		block := make([]byte, 64<<10)
		for loadCtx.Err() == nil {
			if _, err := stream.Write(block); err != nil {
				return
			}
		}
	}()
	select {
	case <-opened:
	case <-loadCtx.Done():
		wg.Wait()
		return loadCtx.Err()
	}
	select {
	case <-time.After(100 * time.Millisecond):
	case <-loadCtx.Done():
		wg.Wait()
		return loadCtx.Err()
	}
	log(map[string]any{"kind": "window-start", "time": float64(time.Now().UnixNano()) / 1e9})
	var before []peer.EgressSample
	if scheduler != nil {
		before = scheduler.Samples()
	}
	for range *workers {
		producer("p1-page", peer.P1, 768<<10, 0)
		producer("low-page", peer.P2, 768<<10, 0)
	}
	for range 4 {
		producer("p1", peer.P1, 8<<10, 2*time.Second)
	}
	producer("p0", peer.P0, 4, 250*time.Millisecond)
	<-loadCtx.Done()
	wg.Wait()
	log(map[string]any{"kind": "window-end", "time": float64(time.Now().UnixNano()) / 1e9})
	if scheduler != nil {
		return checkShare(before, scheduler.Samples(), log)
	}
	return nil
}

// Local mode can judge share directly from native scheduler counters. Agent
// mode uses the same counters on the source agent's observation stream.
func checkShare(before, after []peer.EgressSample, log func(any)) error {
	var p1, total uint64
	for _, sample := range after {
		bytes := sample.BytesWhileP1Backlogged
		for _, old := range before {
			if old.Peer == sample.Peer && old.Class == sample.Class {
				bytes -= old.BytesWhileP1Backlogged
			}
		}
		total += bytes
		if sample.Class == peer.P1 {
			p1 += bytes
		}
	}
	// Local mode uses the ADR default 30% and a 4096-byte chunk.
	ok := total > 0 && float64(p1+4096) >= .30*float64(total)
	log(map[string]any{"kind": "p1-share", "p1_backlogged_bytes": p1, "total_backlogged_bytes": total, "chunk_bytes": 4096, "ok": ok})
	if !ok {
		return fmt.Errorf("P1 backlogged share below 30%% less one chunk (or no backlogged bytes): %d/%d", p1, total)
	}
	return nil
}

func windowCancelled(ctx context.Context, at time.Time) bool {
	if ctx.Err() != nil {
		return true
	}
	end, ok := ctx.Deadline()
	return ok && !at.Before(end)
}
