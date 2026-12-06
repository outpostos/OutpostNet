package state

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

// Existing GC/partition and interval-hash scenarios can exercise the real wire
// codecs over either HTTP or the agent socket, retaining their fault injectors.
// No environment setting preserves their original in-memory test path.
func matrixSyncer(t *testing.T, from string, target *GossipEngine) *HTTPSyncer {
	mode := os.Getenv("OUTPOSTNET_TEST_TRANSPORT")
	if mode == "" {
		return nil
	}
	t.Helper()
	if mode != "http" && mode != "agent" {
		t.Fatalf("unknown test transport %q", mode)
	}
	if mode == "http" {
		h, err := NewHTTPHandler(HTTPHandlerConfig{NodeID: target.nodeID, Engine: target, AuthToken: "matrix"})
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(h)
		t.Cleanup(server.Close)
		s, err := NewHTTPSyncer(HTTPSyncerConfig{NodeID: from, AuthToken: "matrix", Client: server.Client()})
		if err != nil {
			t.Fatal(err)
		}
		// Redirect requests to the fixed test listener without changing peer IDs.
		s.client.Transport = &matrixHTTP{base: server.Client().Transport, address: server.URL}
		return s
	}
	dir, err := os.MkdirTemp("", "matrix-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	h, err := NewPeerHandler(PeerHandlerConfig{NodeID: target.nodeID, Engine: target})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "agent.sock")
	server, err := peer.ListenUnix(context.Background(), path, func(ctx context.Context, r peer.Request) ([]byte, error) { r.Source = from; return h(ctx, r) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	s, err := NewPeerSyncer(PeerSyncerConfig{NodeID: from, Service: "state", Transport: peer.NewSocketClient(path)})
	if err != nil {
		t.Fatal(err)
	}
	return s.HTTPSyncer
}

type matrixHTTP struct {
	base    http.RoundTripper
	address string
}

func (m *matrixHTTP) RoundTrip(r *http.Request) (*http.Response, error) {
	copy := r.Clone(r.Context())
	u, _ := url.Parse(m.address)
	copy.URL.Scheme = u.Scheme
	copy.URL.Host = u.Host
	base := m.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(copy)
}
