package tunnel

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

// Darwin can allocate a dual-stack wildcard socket a port already occupied by
// an IPv4 loopback socket (golang/go#67226). The server's handshake reply then
// goes to that unrelated socket, and retransmission cannot repair the dial.
func TestDialIPv4WithOccupiedLoopbackPorts(t *testing.T) {
	const holders = 512
	occupied := make([]*net.UDPConn, 0, holders)
	for range holders {
		c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		occupied = append(occupied, c)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ln, err := Listen(ctx, ServerConfig{ListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan struct{})
	go func() {
		defer close(accepted)
		for {
			c, err := ln.Accept(ctx)
			if err != nil {
				return
			}
			defer c.CloseWithError(0, "done")
		}
	}()
	defer func() { ln.Close(); <-accepted }()
	for attempt := range 128 {
		c, err := Dial(ctx, ClientConfig{ServerAddr: ln.Addr().String()})
		if err != nil {
			// Identify a misdirected server reply, rather than attributing every
			// timeout to the kernel bug or to host load.
			for _, holder := range occupied {
				holder.SetReadDeadline(time.Now().Add(time.Millisecond))
				var packet [2048]byte
				n, from, readErr := holder.ReadFromUDP(packet[:])
				if readErr == nil && from.String() == ln.Addr().String() {
					t.Fatalf("dial %d: %v; server reply (%d bytes) delivered to unrelated IPv4 socket %s", attempt, err, n, holder.LocalAddr())
				}
			}
			t.Fatalf("dial %d: %v", attempt, err)
		}
		c.CloseWithError(0, "done")
	}
}

func TestDialAddressFamilies(t *testing.T) {
	for _, host := range []string{"127.0.0.1", "::1", "localhost"} {
		t.Run(host, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			addr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(host, "0"))
			if err != nil {
				t.Fatal(err)
			}
			ln, err := Listen(ctx, ServerConfig{ListenAddr: addr.String()})
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			accepted := make(chan *quic.Conn, 1)
			go func() {
				c, _ := ln.Accept(ctx)
				accepted <- c
			}()
			_, port, err := net.SplitHostPort(ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			client, err := Dial(ctx, ClientConfig{ServerAddr: net.JoinHostPort(host, port)})
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseWithError(0, "done")
			select {
			case server := <-accepted:
				if server == nil {
					t.Fatal("server did not accept")
				}
				server.CloseWithError(0, "done")
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func TestDialPreservesTLSName(t *testing.T) {
	for _, explicit := range []string{"", "LOCALHOST"} {
		t.Run("explicit="+explicit, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			addr, err := net.ResolveUDPAddr("udp", "localhost:0")
			if err != nil {
				t.Fatal(err)
			}
			cert, err := tlsutil.GenerateSelfSignedCert()
			if err != nil {
				t.Fatal(err)
			}
			leaf, err := x509.ParseCertificate(cert.Certificate[0])
			if err != nil {
				t.Fatal(err)
			}
			roots := x509.NewCertPool()
			roots.AddCert(leaf)
			sni := make(chan string, 1)
			serverTLS := tlsutil.ServerTLSConfig(cert)
			serverTLS.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				select {
				case sni <- hello.ServerName:
				default:
				}
				return nil, nil
			}
			ln, err := Listen(ctx, ServerConfig{ListenAddr: addr.String(), TLS: serverTLS})
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			_, port, _ := net.SplitHostPort(ln.Addr().String())
			clientTLS := tlsutil.ClientTLSConfig(false)
			clientTLS.RootCAs = roots
			clientTLS.ServerName = explicit
			client, err := Dial(ctx, ClientConfig{ServerAddr: net.JoinHostPort("localhost", port), TLS: clientTLS})
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseWithError(0, "done")
			server, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer server.CloseWithError(0, "done")
			want := explicit
			if want == "" {
				want = "localhost"
			}
			if got := <-sni; got != want {
				t.Fatalf("TLS server name = %q, want %q", got, want)
			}
			if clientTLS.ServerName != explicit {
				t.Fatalf("shared TLS config mutated: ServerName = %q", clientTLS.ServerName)
			}
		})
	}
}
