package agent

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/agentconfig"
	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

// Exercise the real socket -> agent -> inner TLS -> QUIC -> agent -> host
// path at the unchanged Range #160 bandwidth and chunk budgets.
func TestPeerBackloggedPagesAtRangeCapacity(t *testing.T) {
	runPeerBackloggedPagesAtRangeCapacity(t, []string{"b", "c"})
}

// Real hosts can have push and pull exchanges active on the same destination
// as the large priority probes. Both P2 pages must still finish before the
// existing exchange deadline, with the original latency and share gates.
func TestPeerBackloggedPagesWithSamePeerExchanges(t *testing.T) {
	runPeerBackloggedPagesAtRangeCapacity(t, []string{"b", "c", "d", "d"})
}

func runPeerBackloggedPagesAtRangeCapacity(t *testing.T, competingPeers []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "net-p2-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ca, key, err := tlsutil.GenerateCA(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := tls.X509KeyPair(ca, key)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, ca, 0600); err != nil {
		t.Fatal(err)
	}
	disabled := false
	config := func(node string) *agentconfig.Config {
		cert, key, err := tlsutil.IssueNode(issuer, node, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		cp, kp := filepath.Join(dir, node+".pem"), filepath.Join(dir, node+".key")
		if err := os.WriteFile(cp, cert, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(kp, key, 0600); err != nil {
			t.Fatal(err)
		}
		return &agentconfig.Config{NodeID: node, HealthAddr: loopbackAny, Metrics: agentconfig.MetricsConfig{Addr: loopbackAny}, Persistence: agentconfig.PersistenceConfig{Enabled: &disabled}, Management: agentconfig.ManagementConfig{SocketPath: filepath.Join(dir, node+".mgmt")}, TLS: agentconfig.TLSConfig{CAFile: caPath, CertFile: cp, KeyFile: kp}, Tunnels: []agentconfig.TunnelConfig{{Role: "server", ListenAddr: loopbackAny}}, PeerTransport: agentconfig.PeerTransportConfig{SocketPath: filepath.Join(dir, node+".sock")}}
	}
	hostPath := filepath.Join(dir, "host.sock")
	var bulkReceived atomic.Int64
	host, err := peer.ListenUnix(ctx, hostPath, func(_ context.Context, r peer.Request) ([]byte, error) {
		if r.Source != "a" {
			return nil, fmt.Errorf("unexpected authenticated source %q", r.Source)
		}
		return []byte("remote-ack"), nil
	}, func(_ context.Context, r peer.Request) (io.ReadWriteCloser, error) {
		x, y := net.Pipe()
		go func() {
			defer y.Close()
			var buf [4096]byte
			for {
				n, err := y.Read(buf[:])
				bulkReceived.Add(int64(n))
				if err != nil {
					return
				}
			}
		}()
		return x, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ac := config("a")
	ac.PeerTransport.Routes = map[string]string{}
	for _, node := range []string{"b", "c", "d"} {
		cfg := config(node)
		cfg.PeerTransport.Endpoints = map[string]string{"range.priority": hostPath}
		remote := runAgent(t, New(cfg, logger))
		ac.Tunnels = append(ac.Tunnels, agentconfig.TunnelConfig{Role: "client", RemoteRegion: node, RemoteAddr: tunnelServerAddr(t, remote, 0)})
		ac.PeerTransport.Routes[node] = node
	}
	ac.Egress = peer.EgressConfig{BytesPerSecond: 524288, ChunkBytes: 4096, P1Percent: 30, P0BurstBytes: 4096, P0BytesPerSecond: 52428, P0Sources: []string{"range.priority"}}
	a := runAgent(t, New(ac, logger))
	wire := peer.NewSocketClient(ac.PeerTransport.SocketPath)
	// Wait for all routes before starting the independent measurement window.
	for _, node := range []string{"b", "c", "d"} {
		for {
			if _, err := wire.Message(ctx, node, "range.priority", peer.P1, nil); err == nil {
				break
			}
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	loadCtx, stopLoad := context.WithTimeout(ctx, 45*time.Second)
	defer stopLoad()
	loadEnd, _ := loadCtx.Deadline()
	ended := func() bool { return loadCtx.Err() != nil || !time.Now().Before(loadEnd) }
	bulk, err := wire.OpenStream(loadCtx, "d", "range.priority", peer.P3)
	if err != nil {
		t.Fatal(err)
	}
	defer bulk.Close()
	if _, err := bulk.Write(make([]byte, 32<<10)); err != nil {
		t.Fatal(err)
	}
	for bulkReceived.Load() == 0 {
		if ended() {
			t.Fatal("P3 had no remote receipt")
		}
		time.Sleep(time.Millisecond)
	}
	for _, s := range a.tunnels.PeerConnectionSamples() {
		if !s.Ready {
			t.Fatalf("resident peer %s not ready", s.Peer)
		}
		encoded, _ := json.Marshal(s)
		t.Logf("NET-111 connection %s", encoded)
	}
	before := a.tunnels.EgressSamples()
	latency := newEgressLatencyProbe(t)

	var wg sync.WaitGroup
	// Concurrent exchanges continuously offer P2 pages, as product push and
	// pull do, including exchanges to the priority destination. No physical
	// IO is mocked or performed under the arbiter.
	for _, node := range competingPeers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !ended() {
				out, err := wire.Message(loadCtx, node, "range.priority", peer.P2, make([]byte, 768<<10))
				if ended() {
					return
				}
				if err != nil || string(out) != "remote-ack" {
					t.Errorf("background %s: %q %v", node, out, err)
					return
				}
			}
		}()
	}
	// P3 stays offered and pauses while the congested high classes are ready.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !ended() {
			if _, err := bulk.Write(make([]byte, 64<<10)); err != nil {
				return
			}
		}
	}()
	var completed [4]atomic.Int64
	var p0Max, p1Max atomic.Int64
	recordMax := func(target *atomic.Int64, d time.Duration) {
		for old := target.Load(); int64(d) > old; old = target.Load() {
			if target.CompareAndSwap(old, int64(d)) {
				return
			}
		}
	}
	for i, class := range []peer.Class{peer.P1, peer.P1, peer.P2, peer.P2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !ended() {
				start := time.Now()
				out, err := wire.Message(loadCtx, "d", "range.priority", class, make([]byte, 768<<10))
				if ended() {
					return
				}
				if err != nil || string(out) != "remote-ack" {
					t.Errorf("producer %d class %d after %s: %q %v", i, class, time.Since(start), out, err)
					return
				}
				completed[i].Add(1)
			}
		}()
	}
	for producer := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sequence := 0; !ended(); sequence++ {
				start := latency.begin()
				_, err := wire.Message(loadCtx, "d", "range.priority", peer.P1, make([]byte, 8<<10))
				elapsed := time.Since(start.at)
				latency.end(start, elapsed, "P1", producer, sequence, err)
				recordMax(&p1Max, elapsed)
				if elapsed > time.Second {
					t.Errorf("small P1 latency %s > 1s", elapsed)
				}
				if ended() {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				select {
				case <-loadCtx.Done():
					return
				case <-time.After(2 * time.Second):
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for sequence := 0; !ended(); sequence++ {
			start := latency.begin()
			_, err := wire.Message(loadCtx, "d", "range.priority", peer.P0, []byte("stop"))
			elapsed := time.Since(start.at)
			latency.end(start, elapsed, "P0", 0, sequence, err)
			recordMax(&p0Max, elapsed)
			if elapsed > 500*time.Millisecond {
				t.Errorf("P0 latency %s > 500ms", elapsed)
			}
			if os.Getenv("OUTPOSTNET_STARTUP_DIAGNOSTIC") == "1" && sequence == 0 {
				if err != nil {
					t.Errorf("startup P0 response: %v", err)
				}
				stopLoad()
			}
			if ended() {
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			select {
			case <-loadCtx.Done():
				return
			case <-time.After(250 * time.Millisecond):
			}
		}
	}()
	<-loadCtx.Done()
	wg.Wait()
	if os.Getenv("OUTPOSTNET_STARTUP_DIAGNOSTIC") == "1" {
		t.Logf("NET-111 first-response-only diagnostic P0 max=%s small P1 max=%s", time.Duration(p0Max.Load()), time.Duration(p1Max.Load()))
		return
	}
	for i := range completed {
		if completed[i].Load() == 0 {
			t.Errorf("producer %d completed no remote exchanges", i)
		}
	}
	var total, p1, allBytes uint64
	for _, v := range a.tunnels.EgressSamples() {
		for _, old := range before {
			if old.Peer == v.Peer && old.Class == v.Class {
				v.BytesWhileP1Backlogged -= old.BytesWhileP1Backlogged
				v.Bytes -= old.Bytes
			}
		}
		total += v.BytesWhileP1Backlogged
		allBytes += v.Bytes
		if v.Class == peer.P1 {
			p1 += v.BytesWhileP1Backlogged
		}
	}
	if total == 0 || float64(p1+4096) < .30*float64(total) {
		t.Errorf("P1 lost its backlogged share: %d/%d", p1, total)
	}
	t.Logf("P0 max=%s small P1 max=%s P1 backlogged share=%.4f P1=%d total=%d all bytes=%d remote P3 bytes=%d", time.Duration(p0Max.Load()), time.Duration(p1Max.Load()), float64(p1)/float64(total), p1, total, allBytes, bulkReceived.Load())
	t.Logf("remote completions=[%d %d %d %d], samples=%+v", completed[0].Load(), completed[1].Load(), completed[2].Load(), completed[3].Load(), a.tunnels.EgressSamples())
}
