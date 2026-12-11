package tunnel

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

// OnStateChange is the hook: release Connect and Close from the same point,
// without ordering the old cancel write after/before Close's read.
func TestManagedClientConnectCloseHandoff(t *testing.T) {
	ready, release := make(chan struct{}), make(chan struct{})
	mc := NewManagedClient(ManagedClientConfig{
		OnStateChange: func(s ConnState) {
			if s == StateConnected {
				close(ready)
				<-release
			}
		},
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connected, closed := make(chan error, 1), make(chan error, 1)
	var dialCtx context.Context
	// No transport is needed to test cancellation ownership. The remaining
	// tests below exercise real QUIC authentication and connection shutdown.
	go func() {
		connected <- mc.connect(ctx, func(ctx context.Context, _ ClientConfig) (*quic.Conn, error) { dialCtx = ctx; return nil, nil })
	}()
	select {
	case <-ready:
	case err := <-connected:
		t.Fatalf("Connect before handoff: %v", err)
	case <-ctx.Done():
		t.Fatal("Connect did not reach handoff")
	}
	go func() { close(release); closed <- mc.Close() }()
	for _, done := range []chan error{connected, closed} {
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("Connect/Close did not finish")
		}
	}
	if mc.Connected() || mc.State() != StateDisconnected {
		t.Fatalf("client reopened after Close: %+v", mc.Status())
	}
	if !errors.Is(dialCtx.Err(), context.Canceled) {
		t.Fatalf("Close lost the dial cancellation: %v", dialCtx.Err())
	}
}

func TestManagedClientCloseDuringConnect(t *testing.T) {
	_, addr := newTestServerWithToken(t, "test")
	var mc *ManagedClient
	mc = NewManagedClient(ManagedClientConfig{
		ClientConfig: ClientConfig{ServerAddr: addr, TLS: tlsutil.ClientTLSConfig(true), Token: "test"},
		OnStateChange: func(s ConnState) {
			if s == StateConnecting {
				_ = mc.Close()
			}
		},
	}, nil)
	defer mc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mc.Connect(ctx); err == nil {
		t.Fatal("Connect succeeded after Close during initial dial")
	}
	if mc.Connected() || mc.State() != StateDisconnected {
		t.Fatalf("closed client: %+v", mc.Status())
	}
	if err := mc.Connect(ctx); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Connect after Close = %v, want net.ErrClosed", err)
	}
}

func TestManagedClientCloseDuringAuthentication(t *testing.T) {
	cert, err := tlsutil.GenerateSelfSignedCert()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := quic.ListenAddr("127.0.0.1:0", tlsutil.ServerTLSConfig(cert), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	authStarted := make(chan struct{})
	go func() {
		conn, err := listener.Accept(ctx)
		if err != nil {
			return
		}
		defer conn.CloseWithError(0, "test done")
		stream, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}
		if _, err := io.ReadAll(stream); err != nil {
			return
		}
		close(authStarted)
		// Never send an auth response. Close must interrupt the blocked client read.
		<-conn.Context().Done()
	}()
	mc := NewManagedClient(ManagedClientConfig{ClientConfig: ClientConfig{
		ServerAddr: listener.Addr().String(), TLS: tlsutil.ClientTLSConfig(true), Token: "test",
	}}, nil)
	defer mc.Close()
	done := make(chan error, 1)
	go func() { done <- mc.Connect(ctx) }()
	select {
	case <-authStarted:
	case <-ctx.Done():
		t.Fatal("auth did not start")
	}
	if err := mc.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("authentication succeeded after Close")
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel the blocked auth read")
	}
	if mc.State() != StateDisconnected || mc.Connected() {
		t.Fatalf("closed client: %+v", mc.Status())
	}
}

func TestManagedClientCloseStopsInitialRetry(t *testing.T) {
	failed := make(chan struct{}, 1)
	mc := NewManagedClient(ManagedClientConfig{
		ClientConfig:          ClientConfig{ServerAddr: "invalid"},
		InitialReconnectDelay: time.Hour, MaxReconnectDelay: time.Hour,
		OnStateChange: func(s ConnState) {
			if s == StateDisconnected {
				select {
				case failed <- struct{}{}:
				default:
				}
			}
		},
	}, nil)
	defer mc.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { mc.ConnectUntilReady(ctx); close(done) }()
	select {
	case <-failed:
	case <-time.After(time.Second):
		t.Fatal("initial failure missing")
	}
	if err := mc.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close left ConnectUntilReady backing off")
	}
}

func TestManagedClientCloseDuringReconnect(t *testing.T) {
	_, addr := newTestServerWithToken(t, "test")
	closed := make(chan struct{})
	var mc *ManagedClient
	mc = NewManagedClient(ManagedClientConfig{
		ClientConfig: ClientConfig{ServerAddr: addr, TLS: tlsutil.ClientTLSConfig(true), Token: "test"},
		OnStateChange: func(s ConnState) {
			if s == StateReconnecting {
				_ = mc.Close()
				close(closed)
			}
		},
	}, nil)
	defer mc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mc.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	mc.mu.RLock()
	conn := mc.conn
	mc.mu.RUnlock()
	// Lose only this connection. Keep the listener serving until its context
	// is cancelled by cleanup, so the server accept loop cannot spin on Close.
	if err := conn.CloseWithError(0, "test connection loss"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("reconnection did not start")
	}
	if mc.State() != StateDisconnected || mc.Connected() {
		t.Fatalf("client reopened: %+v", mc.Status())
	}
}
