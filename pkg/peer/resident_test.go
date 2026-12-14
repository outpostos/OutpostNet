package peer

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

func TestResidentLifecycleAndReverseCalls(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ca, key, _ := tlsutil.GenerateCA(time.Now())
	issuer, _ := tls.X509KeyPair(ca, key)
	identity := func(node string) *tlsutil.Identity {
		cert, key, err := tlsutil.IssueNode(issuer, node, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		pair, err := tls.X509KeyPair(cert, key)
		if err != nil {
			t.Fatal(err)
		}
		id, err := tlsutil.NewIdentity(pair, ca, node, nil)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	aID, bID := identity("a"), identity("b")
	aRaw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	bRaw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	aLN, bLN := ratedListener{aRaw}, ratedListener{bRaw}
	var reachable atomic.Bool
	reachable.Store(true)
	var dials atomic.Int64
	var metricsMu sync.Mutex
	var observed []ConnectionSample
	open := func(addr string) StreamOpener {
		return func(ctx context.Context, _, _ string) (io.ReadWriteCloser, error) {
			dials.Add(1)
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return &ratedConn{Conn: conn}, nil
		}
	}
	a, err := NewResidentTransport(ctx, aID, open(bLN.Addr().String()), func() map[string]bool { return map[string]bool{"b": reachable.Load()} }, func(s ConnectionSample) { metricsMu.Lock(); observed = append(observed, s); metricsMu.Unlock() })
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := NewResidentTransport(ctx, bID, open(aLN.Addr().String()), func() map[string]bool { return map[string]bool{"a": reachable.Load()} }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	started, canceled := make(chan struct{}), make(chan struct{})
	handler := func(ctx context.Context, r Request) ([]byte, error) {
		if r.Service == "blocked" {
			close(started)
			<-ctx.Done()
			close(canceled)
			return nil, ctx.Err()
		}
		return []byte(r.Source), nil
	}
	aServer := ServeResidentTunnel(ctx, aLN, a, handler, nil, nil)
	defer aServer.Close()
	bServer := ServeResidentTunnel(ctx, bLN, b, handler, nil, nil)
	defer bServer.Close()
	wait := func(ready bool, setups uint64) {
		t.Helper()
		for {
			samples := a.Samples()
			for _, s := range samples {
				if s.Peer == "b" && s.Ready == ready && s.Setups >= setups {
					return
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal("resident readiness", samples)
			case <-time.After(time.Millisecond):
			}
		}
	}
	// No business message has run. Membership/link state alone must authenticate.
	wait(true, 1)
	initialDials := dials.Load()
	for range 10 {
		var wg sync.WaitGroup
		for _, p := range []*ResidentTransport{a, b} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				node, source := "b", "a"
				if p == b {
					node, source = "a", "b"
				}
				out, err := p.Message(ctx, node, "echo", P0, []byte("first"))
				if err != nil || string(out) != source {
					t.Errorf("source %q: %v", out, err)
				}
			}()
		}
		wg.Wait()
	}
	if dials.Load() != initialDials {
		t.Fatal("a business call dialed")
	}
	blockedCtx, stopBlocked := context.WithCancel(ctx)
	blockedDone := make(chan error, 1)
	go func() { _, err := a.Message(blockedCtx, "b", "blocked", P1, nil); blockedDone <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("blocked callback not reached")
	}
	stopBlocked()
	if err := <-blockedDone; err == nil {
		t.Fatal("cancelled call succeeded")
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("remote callback was not canceled")
	}
	if out, err := a.Message(ctx, "b", "echo", P1, nil); err != nil || string(out) != "a" {
		t.Fatal("cancellation broke another stream", err)
	}
	if dials.Load() != initialDials {
		t.Fatal("cancellation replaced resident session")
	}

	// An unknown peer cannot trigger a dial, even when a caller waits for it.
	callCtx, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	if _, err := a.Message(callCtx, "unknown", "echo", P1, nil); err == nil {
		t.Fatal("unknown peer succeeded")
	}
	stop()
	if dials.Load() != initialDials {
		t.Fatal("unknown business call dialed")
	}
	reachable.Store(false)
	wait(false, 1)
	// A queued request is released by a background reconnection. There is no
	// automatic replay after an ambiguous remote outcome.
	result := make(chan error, 1)
	go func() { _, err := a.Message(ctx, "b", "echo", P0, []byte("queued")); result <- err }()
	recoveryStart := time.Now()
	reachable.Store(true)
	wait(true, 2)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	samples := a.Samples()
	var recovered ConnectionSample
	for _, s := range samples {
		if s.Peer == "b" {
			recovered = s
		}
	}
	if recovered.Reconnects != 1 || recovered.Setup <= 0 || recovered.Recovery <= 0 || time.Since(recoveryStart) > 2*time.Second {
		t.Fatal("connection recovery metrics", recovered)
	}
	metricsMu.Lock()
	defer metricsMu.Unlock()
	if len(observed) != 2 {
		t.Fatal("setup observations", observed)
	}
	t.Logf("NET-111 recovery %s", fmt.Sprintf(`{"setup_ns":%d,"recovery_ns":%d,"reconnects":%d}`, recovered.Setup, recovered.Recovery, recovered.Reconnects))
}

func TestResidentReconcilePrunesDepartedPeers(t *testing.T) {
	ca, key, err := tlsutil.GenerateCA(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := tls.X509KeyPair(ca, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, keyBytes, err := tlsutil.IssueNode(issuer, "z", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(cert, keyBytes)
	if err != nil {
		t.Fatal(err)
	}
	id, err := tlsutil.NewIdentity(pair, ca, "z", nil)
	if err != nil {
		t.Fatal(err)
	}
	// Local identity "z" outranks "b", so the dialer role is skipped and no
	// connection attempt is made; the test drives reconcile in isolation.
	tp := &ResidentTransport{identity: id, peers: map[string]*residentPeer{}}

	tp.reconcile(map[string]PeerPath{"b": {Reachable: true}})
	if got := tp.Samples(); len(got) != 1 || got[0].Peer != "b" {
		t.Fatalf("reachable peer not tracked: %+v", got)
	}
	// Still in membership: keep retaining it even while unreachable.
	tp.reconcile(map[string]PeerPath{"b": {Reachable: false}})
	if got := tp.Samples(); len(got) != 1 || got[0].Peer != "b" {
		t.Fatalf("known peer pruned: %+v", got)
	}
	// Departed from membership with no live session: retained for the grace
	// window so a flap keeps the not-ready sample and blocked dials wait.
	tp.reconcile(map[string]PeerPath{})
	if got := tp.Samples(); len(got) != 1 || got[0].Peer != "b" || got[0].Ready {
		t.Fatalf("departed peer must be kept (not-ready) during grace: %+v", got)
	}
	// Re-added within the grace window: keep the same entry and counters.
	tp.reconcile(map[string]PeerPath{"b": {Reachable: true}})
	if got := tp.Samples(); len(got) != 1 || !tp.peers["b"].goneAt.IsZero() {
		t.Fatalf("re-added peer not restored: %+v", got)
	}
	// Departed again and the grace window elapses with no re-add: prune it.
	tp.reconcile(map[string]PeerPath{})
	tp.peers["b"].goneAt = time.Now().Add(-residentDepartureGrace - time.Second)
	tp.reconcile(map[string]PeerPath{})
	if got := tp.Samples(); len(got) != 0 {
		t.Fatalf("stale departed peer not pruned after grace: %+v", got)
	}
}

// Six Mbit/s per direction, including resident TLS setup and keepalive bytes.
// The real TCP socket remains the IO seam; only the physical serialization rate
// is simulated. No failed connection attempt or timing sample is discarded.
type ratedListener struct{ net.Listener }

func (l ratedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &ratedConn{Conn: c}, nil
}

type ratedConn struct {
	net.Conn
	mu   sync.Mutex
	next time.Time
}

func (c *ratedConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	start := time.Now()
	if c.next.After(start) {
		start = c.next
	}
	c.next = start.Add(time.Duration(float64(len(p)) / 750000 * float64(time.Second)))
	if delay := time.Until(c.next); delay > 0 {
		time.Sleep(delay)
	}
	return c.Conn.Write(p)
}
