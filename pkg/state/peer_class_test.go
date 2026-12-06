package state_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

type classProbe struct{ class peer.Class }

func (*classProbe) Shapes() peer.Shapes { return peer.Shapes{Messages: true} }
func (p *classProbe) Message(_ context.Context, _, _ string, c peer.Class, _ []byte) ([]byte, error) {
	p.class = c
	return nil, errors.New("probe")
}
func (*classProbe) OpenStream(context.Context, string, string, peer.Class) (io.ReadWriteCloser, error) {
	return nil, peer.ErrUnsupported
}

func TestPeerPushClassIsFixedByKeyArea(t *testing.T) {
	p := &classProbe{}
	wire, err := state.NewPeerSyncer(state.PeerSyncerConfig{NodeID: "a", Service: "state", Transport: p, KeyClasses: map[string]peer.Class{"control/": peer.P1, "entity/critical/": peer.P1}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		key   string
		class peer.Class
	}{{"entity/normal/a", peer.P2}, {"control/lease", peer.P1}, {"entity/critical/a", peer.P1}, {"config/a", peer.P2}} {
		_, _ = wire.Push(context.Background(), "b", state.PushRequest{Entries: []state.Entry{{Key: tc.key}}})
		if p.class != tc.class {
			t.Fatalf("%s got class %d want %d", tc.key, p.class, tc.class)
		}
	}
}
