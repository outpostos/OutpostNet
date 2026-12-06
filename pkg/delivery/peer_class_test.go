package delivery_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/delivery"
	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

type categoryProbe struct{ class peer.Class }

func (*categoryProbe) Shapes() peer.Shapes { return peer.Shapes{Messages: true} }
func (p *categoryProbe) Message(_ context.Context, _, _ string, c peer.Class, _ []byte) ([]byte, error) {
	p.class = c
	return nil, errors.New("probe")
}
func (*categoryProbe) OpenStream(context.Context, string, string, peer.Class) (io.ReadWriteCloser, error) {
	return nil, peer.ErrUnsupported
}

func TestPeerDeliveryClassIsDeclaredByCategory(t *testing.T) {
	p := &categoryProbe{}
	wire, err := delivery.NewPeerTransport(delivery.PeerTransportConfig{NodeID: "a", Service: "delivery", Transport: p, PeerProvider: state.NewStaticPeerProvider([]string{"b"}), CategoryClasses: map[string]peer.Class{"emergency": peer.P0, "terminal": peer.P1, "object": peer.P3}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		category string
		class    peer.Class
	}{{"emergency", peer.P0}, {"terminal", peer.P1}, {"normal", peer.P2}, {"object", peer.P3}} {
		e := delivery.Envelope{MessageID: delivery.MessageID{SourceNodeID: "a", SourceIncarnation: "one", Seq: 1}, DestinationNodeID: "b", Mailbox: "box", Category: tc.category, Priority: delivery.P0, ExpiryTime: time.Now().Add(time.Hour), Checksum: delivery.Checksum(nil)}
		_, _ = wire.Send(context.Background(), "b", delivery.Batch{Envelopes: []delivery.Envelope{e}})
		if p.class != tc.class {
			t.Fatalf("%s got class %d want %d", tc.category, p.class, tc.class)
		}
	}
	_, _ = wire.Send(context.Background(), "b", delivery.Batch{Receipts: []delivery.Receipt{{MessageID: delivery.MessageID{SourceNodeID: "b", SourceIncarnation: "one", Seq: 1}, ReceiverNodeID: "a"}}})
	if p.class != peer.P1 {
		t.Fatal("handoff receipts must be platform control")
	}
}
