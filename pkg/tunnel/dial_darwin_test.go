package tunnel

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestDialSocketClosedAfterFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	socket, err := net.ListenUDP("udp4", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	_, err = dialUDPSocket(ctx, ClientConfig{}, socket, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("dial: %v, want canceled", err)
	}
	assertUDPSocketClosed(t, socket)
}

func TestDialSocketClosedAfterConnection(t *testing.T) {
	for _, closeFrom := range []string{"client", "server"} {
		t.Run(closeFrom, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ln, err := Listen(ctx, ServerConfig{ListenAddr: "127.0.0.1:0"})
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			socket, err := net.ListenUDP("udp4", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer socket.Close()
			client, err := dialUDPSocket(ctx, ClientConfig{}, socket, ln.Addr().(*net.UDPAddr))
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseWithError(0, "done")
			server, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer server.CloseWithError(0, "done")
			if closeFrom == "client" {
				client.CloseWithError(0, "done")
			} else {
				server.CloseWithError(0, "done")
			}
			select {
			case <-client.Context().Done():
			case <-ctx.Done():
				t.Fatal("connection did not close")
			}
			assertUDPSocketClosed(t, socket)
		})
	}
}

func assertUDPSocketClosed(t *testing.T, socket *net.UDPConn) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		err := socket.SetWriteDeadline(time.Now())
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("UDP socket still open: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
}
