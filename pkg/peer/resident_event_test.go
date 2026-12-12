package peer

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

func TestResidentPathEventCancelsObsoleteAttempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ca, key, err := tlsutil.GenerateCA(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := tls.X509KeyPair(ca, key)
	if err != nil {
		t.Fatal(err)
	}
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
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewResidentTransport(ctx, identity("b"), func(context.Context, string, string) (io.ReadWriteCloser, error) {
		t.Error("acceptor dialed")
		return nil, net.ErrClosed
	}, func() map[string]bool { return map[string]bool{"a": true} }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	server := ServeResidentTunnel(ctx, ratedListener{ln}, b, nil, nil, nil)
	defer server.Close()
	started, stopped := make(chan struct{}), make(chan struct{})
	var attempts atomic.Int64
	var path atomic.Pointer[PeerPath]
	path.Store(&PeerPath{Reachable: true, Route: "direct", UsableAt: time.Now()})
	a, err := NewResidentTransportWithPaths(ctx, identity("a"), func(ctx context.Context, _, _ string) (io.ReadWriteCloser, error) {
		if attempts.Add(1) == 1 {
			close(started)
			<-ctx.Done()
			close(stopped)
			return nil, ctx.Err()
		}
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
		if err != nil {
			return nil, err
		}
		return &ratedConn{Conn: conn}, nil
	}, func() map[string]PeerPath { return map[string]PeerPath{"b": *path.Load()} }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("old path did not start")
	}
	// The peer stays reachable: a bool-only observer misses this transition.
	a.mu.Lock()
	a.peers["b"].next = time.Now().Add(30 * time.Second)
	a.mu.Unlock()
	selected := time.Now()
	path.Store(&PeerPath{Reachable: true, Route: "relay:r", UsableAt: selected})
	a.Refresh()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("obsolete dial was not cancelled by path event")
	}
	for {
		s := a.Samples()[0]
		if s.Ready {
			if s.Route != "relay:r" || s.Setups != 1 || s.ReadyAt.Sub(selected) > 2*time.Second {
				t.Fatalf("path event recovery: %+v", s)
			}
			return
		}
		if time.Since(selected) > 2*time.Second {
			t.Fatalf("usable relay waited for old attempt/backoff: %+v", s)
		}
		time.Sleep(time.Millisecond)
	}
}
