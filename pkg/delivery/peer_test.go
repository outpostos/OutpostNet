package delivery_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/delivery"
	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

func TestPeerSerialDurableHandoff(t *testing.T) {
	ctx := context.Background()
	var ha, hb peer.MessageHandler
	encodings := make(chan bool, 4)
	a, b := peer.NewSimulatedSerialPair("a", "b", func(ctx context.Context, r peer.Request) ([]byte, error) { return ha(ctx, r) }, func(ctx context.Context, r peer.Request) ([]byte, error) {
		encodings <- bytes.HasPrefix(r.Data, []byte("ONH1"))
		return hb(ctx, r)
	})
	transport := func(node, other string, p peer.PeerTransport) *delivery.PeerTransport {
		wire, err := delivery.NewPeerTransport(delivery.PeerTransportConfig{NodeID: node, Service: "mesh.delivery", Transport: p, PeerProvider: state.NewStaticPeerProvider([]string{other})})
		if err != nil {
			t.Fatal(err)
		}
		return wire
	}
	out, err := delivery.NewOutbox(delivery.Config{NodeID: "a", Dir: t.TempDir(), Transport: transport("a", "b", a)})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	in, err := delivery.NewInbox(delivery.Config{NodeID: "b", Dir: t.TempDir(), Transport: transport("b", "a", b)})
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	ha, err = delivery.NewPeerHandler(delivery.PeerHandlerConfig{NodeID: "a", Outbox: out})
	if err != nil {
		t.Fatal(err)
	}
	hb, err = delivery.NewPeerHandler(delivery.PeerHandlerConfig{NodeID: "b", Inbox: in})
	if err != nil {
		t.Fatal(err)
	}
	id, err := out.Send(ctx, delivery.Envelope{DestinationNodeID: "b", Mailbox: "tasks", Category: "TaskMirror/v1", Payload: []byte("task payload"), WantHandoffReceipt: true, ExpiryTime: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if err = out.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	e, err := in.Receive(ctx, "tasks")
	if err != nil || e.MessageID != id {
		t.Fatalf("delivery: %v", err)
	}
	if err = in.Ack(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err = in.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if status, _ := out.Status(id); status != delivery.HandedOff {
		t.Fatalf("receipt status %s", status)
	}
	if _, err = out.Send(ctx, delivery.Envelope{DestinationNodeID: "b", Mailbox: "tasks", Category: "TaskMirror/v1", Payload: []byte("second task"), ExpiryTime: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err = out.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if <-encodings || !<-encodings {
		t.Fatal("delivery did not negotiate JSON then binary")
	}
	// The original source is fixed by the adapter, independent of caller claims.
	forged := transport("forged", "b", a)
	if _, err = forged.Send(ctx, "b", delivery.Batch{Envelopes: []delivery.Envelope{e}}); err == nil {
		t.Fatal("forged source admitted")
	}
}
func TestAbsentAgentKeepsAcceptingUntilOutboxQuota(t *testing.T) {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "absent-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	wire, err := delivery.NewPeerTransport(delivery.PeerTransportConfig{NodeID: "a", Service: "delivery", Transport: peer.NewSocketClient(filepath.Join(dir, "missing.sock")), PeerProvider: state.NewStaticPeerProvider([]string{"b"})})
	if err != nil {
		t.Fatal(err)
	}
	out, err := delivery.NewOutbox(delivery.Config{NodeID: "a", Dir: t.TempDir(), Transport: wire, QuotaBytes: 3000})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	var ids []delivery.MessageID
	for i := 0; i < 100; i++ {
		id, err := out.Send(ctx, delivery.Envelope{DestinationNodeID: "b", Mailbox: "commands", Category: "control", Payload: make([]byte, 100), ExpiryTime: time.Now().Add(time.Hour)})
		if errors.Is(err, delivery.ErrOutboxFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 || len(ids) == 100 {
		t.Fatal("quota did not bound admission")
	}
	if err = out.Flush(ctx); err == nil {
		t.Fatal("absent agent acknowledged delivery")
	}
	for _, id := range ids {
		if status, _ := out.Status(id); status != delivery.Pending {
			t.Fatal(status)
		}
	}
}
