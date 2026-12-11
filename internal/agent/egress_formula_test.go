package agent

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

// Real stores/codecs/interval hashes, with the same scheduler used by agents.
// Equal steady replicas exclude initial population and change-driven instances.
func TestEgressD7ControlPlaneFormula(t *testing.T) {
	for _, tc := range []struct{ keys, instances int }{{0, 1}, {10, 1}, {20, 1}, {1000, 50}, {10000, 500}} {
		t.Run(fmt.Sprintf("keys%d_instances%d", tc.keys, tc.instances), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			a, _ := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: "a"})
			b, _ := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: "b"})
			for i := 0; i < tc.keys; i++ {
				if _, err := a.Put(ctx, fmt.Sprintf("entity/%06d", i), []byte("steady")); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < tc.instances; i++ {
				if _, err := a.Put(ctx, fmt.Sprintf("instance/%06d", i), []byte("READY")); err != nil {
					t.Fatal(err)
				}
			}
			entries, err := a.ReplicationChangesSince(ctx, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if _, err = b.Apply(ctx, e); err != nil {
					t.Fatal(err)
				}
			}
			sa, _ := peer.NewScheduler(ctx, peer.EgressConfig{})
			sb, _ := peer.NewScheduler(ctx, peer.EgressConfig{})
			la, _ := net.Listen("tcp", loopbackAny)
			lb, _ := net.Listen("tcp", loopbackAny)
			client := func(addr string, s *peer.Scheduler) *peer.Client {
				return &peer.Client{Egress: s, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
				}}
			}
			wa, err := state.NewPeerSyncer(state.PeerSyncerConfig{NodeID: "a", Service: "state", Transport: client(lb.Addr().String(), sa), KeyClasses: map[string]peer.Class{"control/": peer.P1}})
			if err != nil {
				t.Fatal(err)
			}
			wb, err := state.NewPeerSyncer(state.PeerSyncerConfig{NodeID: "b", Service: "state", Transport: client(la.Addr().String(), sb)})
			if err != nil {
				t.Fatal(err)
			}
			ea, err := state.NewGossipEngine(state.GossipConfig{NodeID: "a", Store: a, Syncer: wa, PeerProvider: state.NewStaticPeerProvider([]string{"b"})})
			if err != nil {
				t.Fatal(err)
			}
			eb, err := state.NewGossipEngine(state.GossipConfig{NodeID: "b", Store: b, Syncer: wb, PeerProvider: state.NewStaticPeerProvider([]string{"a"})})
			if err != nil {
				t.Fatal(err)
			}
			ha, _ := state.NewPeerHandler(state.PeerHandlerConfig{NodeID: "a", Engine: ea})
			hb, _ := state.NewPeerHandler(state.PeerHandlerConfig{NodeID: "b", Engine: eb})
			as := peer.Serve(ctx, la, func(context.Context, net.Conn) (string, error) { return "b", nil }, ha, nil, sa)
			defer as.Close()
			bs := peer.Serve(ctx, lb, func(context.Context, net.Conn) (string, error) { return "a", nil }, hb, nil, sb)
			defer bs.Close()
			if err = ea.SyncOnce(ctx); err != nil {
				t.Fatal(err)
			} // Establish source cursor; initial population is not measured.
			bytesOut := func() uint64 {
				var n uint64
				for _, s := range sa.Samples() {
					n += s.Bytes
				}
				return n
			}
			before := bytesOut()
			// Three control updates each 10s; both peers pull equal roots every 5s.
			for round := 0; round < 2; round++ {
				for _, key := range []string{"control/lease", "control/link", "control/election"} {
					if _, err = a.Put(ctx, key, []byte("sequence-0001")); err != nil {
						t.Fatal(err)
					}
				}
				if err = ea.SyncOnce(ctx); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 2; i++ {
					if err = ea.AntiEntropyOnce(ctx); err != nil {
						t.Fatal(err)
					}
					if err = eb.AntiEntropyOnce(ctx); err != nil {
						t.Fatal(err)
					}
				}
			}
			measured := float64(bytesOut()-before) / 20
			// D7 worked example: fixed push page + equal-root exchanges, no per-instance renewals.
			predicted := 220.0
			if tc.keys+tc.instances+3 <= 32 {
				predicted = 200 + 28.75*float64(tc.keys+tc.instances+3)
			}
			if measured < predicted*.8 || measured > predicted*1.2 {
				t.Fatalf("D7 predicted=%.2f measured=%.2f B/s (K=%d I=%d)", predicted, measured, tc.keys, tc.instances)
			}
			t.Logf("K=%d I=%d predicted=%.2f measured=%.2f B/s deviation=%.2f%%", tc.keys, tc.instances, predicted, measured, 100*(measured/predicted-1))
		})
	}
}
