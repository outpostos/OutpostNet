package state_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

func TestPeerReplicationPreservesBatchVisibility(t *testing.T) {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "state-peer-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	client := peer.NewSocketClient(filepath.Join(dir, "agent.sock"))
	wire, err := state.NewPeerSyncer(state.PeerSyncerConfig{NodeID: "writer@edge", Transport: client, Service: "mesh.state"})
	if err != nil {
		t.Fatal(err)
	}
	source, _ := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: "writer@edge"})
	target, _ := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: "reader:edge"})
	engine, err := state.NewGossipEngine(state.GossipConfig{NodeID: "reader:edge", Store: target, Syncer: wire})
	if err != nil {
		t.Fatal(err)
	}
	h, err := state.NewPeerHandler(state.PeerHandlerConfig{NodeID: "reader:edge", Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := peer.ListenUnix(ctx, filepath.Join(dir, "agent.sock"), func(ctx context.Context, r peer.Request) ([]byte, error) { r.Source = "writer@edge"; return h(ctx, r) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	_, err = source.PutBatch(ctx, []state.BatchMutation{{Key: "a", Value: []byte("one")}, {Key: "b", Value: []byte("two")}})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := source.ReplicationChangesSince(ctx, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = wire.Push(ctx, "reader:edge", state.PushRequest{Entries: entries[:1]}); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 0 {
		t.Fatal("half batch visible")
	}
	if _, err = wire.Push(ctx, "reader:edge", state.PushRequest{Entries: entries[1:]}); err != nil {
		t.Fatal(err)
	}
	if got, _ := target.ListEntries(ctx); len(got) != 2 {
		t.Fatal("complete batch not visible")
	}
}
