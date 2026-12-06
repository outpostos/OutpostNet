package peer_test

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

func TestTunnelBindsFinalDestinationAndOriginalSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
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
	a, b := identity("a"), identity("b")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := peer.ServeTunnel(ctx, ln, b, func(ctx context.Context, r peer.Request) ([]byte, error) { return []byte(r.Source), nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	wire, err := peer.NewTunnelTransport(a, func(ctx context.Context, node, service string) (io.ReadWriteCloser, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	})
	if err != nil {
		t.Fatal(err)
	}
	source, err := wire.Message(ctx, "b", "state", peer.P1, nil)
	if err != nil || string(source) != "a" {
		t.Fatalf("source %q: %v", source, err)
	}
	if _, err = wire.Message(ctx, "forged-destination", "state", peer.P1, nil); err == nil {
		t.Fatal("relay redirected to wrong authenticated node")
	}
	if a.Stats().ClaimRejected == 0 {
		t.Fatal("destination mismatch not counted")
	}
	// A self-signed/foreign-group connection cannot invoke the remote handler.
	foreignCA, foreignKey, _ := tlsutil.GenerateCA(time.Now())
	foreignIssuer, _ := tls.X509KeyPair(foreignCA, foreignKey)
	cert, key, _ := tlsutil.IssueNode(foreignIssuer, "foreign", time.Now())
	pair, _ := tls.X509KeyPair(cert, key)
	foreign, _ := tlsutil.NewIdentity(pair, foreignCA, "foreign", nil)
	bad, _ := peer.NewTunnelTransport(foreign, func(ctx context.Context, node, service string) (io.ReadWriteCloser, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	})
	if _, err = bad.Message(ctx, "b", "state", peer.P1, nil); err == nil {
		t.Fatal("foreign identity accepted")
	}
}
