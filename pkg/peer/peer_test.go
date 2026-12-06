package peer_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

func TestSocketWaitsForRemoteResultAndFailsOnAgentExit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	dir, err := os.MkdirTemp("", "peer-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "agent.sock")
	srv, err := peer.ListenUnix(ctx, path, func(ctx context.Context, r peer.Request) ([]byte, error) {
		close(entered)
		select {
		case <-release:
			return []byte("remote-store-ack"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	client := peer.NewSocketClient(path)
	result := make(chan error, 1)
	go func() { _, err := client.Message(ctx, "node-b", "mesh.state", peer.P1, []byte("page")); result <- err }()
	<-entered
	select {
	case err := <-result:
		t.Fatalf("agent acknowledged before remote Store: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	srv.Close()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("agent exit acknowledged page")
		}
	case <-time.After(time.Second):
		t.Fatal("agent exit did not interrupt request")
	}
	if _, err := client.Message(ctx, "node-b", "mesh.state", peer.P1, nil); err == nil {
		t.Fatal("absent agent succeeded")
	}
}

func TestSimulatedSerialSupportsOnlyMessages(t *testing.T) {
	a, b := peer.NewSimulatedSerialPair("a", "b", nil, func(ctx context.Context, r peer.Request) ([]byte, error) {
		if r.Source != "a" || r.Node != "b" || r.Class != peer.P3 {
			t.Errorf("metadata lost: %+v", r)
		}
		return append([]byte("remote:"), r.Data...), nil
	})
	if !a.Shapes().Messages || a.Shapes().Streams || b.Shapes().Streams {
		t.Fatal("serial capabilities")
	}
	got, err := a.Message(context.Background(), "b", "state", peer.P3, []byte("page"))
	if err != nil || string(got) != "remote:page" {
		t.Fatalf("serial result %q %v", got, err)
	}
	if _, err = a.OpenStream(context.Background(), "b", "stream", peer.P2); !errors.Is(err, peer.ErrUnsupported) {
		t.Fatal(err)
	}
	if _, err = a.Message(context.Background(), "c", "state", peer.P2, nil); err == nil {
		t.Fatal("serial misrouted destination")
	}
}

func TestSocketPreservesRemoteBytesAndCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir, err := os.MkdirTemp("", "peer-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	remote := []byte{0, 255, 1, 2, 3}
	srv, err := peer.ListenUnix(ctx, filepath.Join(dir, "s"), func(ctx context.Context, r peer.Request) ([]byte, error) {
		if r.Class == peer.P0 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return remote, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c := peer.NewSocketClient(filepath.Join(dir, "s"))
	got, err := c.Message(ctx, "b", "state", peer.P1, nil)
	if err != nil || !bytes.Equal(got, remote) {
		t.Fatalf("remote bytes changed: %v %v", got, err)
	}
	timeout, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	if _, err = c.Message(timeout, "b", "state", peer.P0, nil); err == nil {
		t.Fatal("cancelled request acknowledged")
	}
	if _, err = c.OpenStream(ctx, "b", "stream", peer.P2); err == nil {
		t.Fatal("unsupported remote stream succeeded")
	}
}
