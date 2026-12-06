package delivery

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

type testTransport interface {
	Transport
	Register(string, *Inbox, *Outbox)
}

func newTestTransport(t *testing.T) testTransport {
	mode := os.Getenv("OUTPOSTNET_TEST_TRANSPORT")
	if mode == "" {
		return NewMemoryTransport()
	}
	if mode != "http" && mode != "agent" {
		t.Fatalf("unknown transport %q", mode)
	}
	m := &matrixTransport{t: t, mode: mode, peers: map[string]memoryPeer{}, addresses: map[string]string{}}
	if mode == "agent" {
		var err error
		m.dir, err = os.MkdirTemp("", "delivery-matrix-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(m.dir) })
	}
	return m
}

type matrixTransport struct {
	t         *testing.T
	mode, dir string
	mu        sync.Mutex
	peers     map[string]memoryPeer
	addresses map[string]string
}

func (m *matrixTransport) Register(node string, in *Inbox, out *Outbox) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.peers[node] = memoryPeer{in, out}
	if m.addresses[node] != "" {
		return
	}
	if m.mode == "http" {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			m.mu.Lock()
			p := m.peers[node]
			m.mu.Unlock()
			h, err := NewHTTPHandler(HTTPHandlerConfig{NodeID: node, Inbox: p.in, Outbox: p.out, AuthToken: "matrix"})
			if err != nil {
				http.Error(w, "unavailable", 503)
				return
			}
			h.ServeHTTP(w, r)
		}))
		m.t.Cleanup(s.Close)
		m.addresses[node] = s.URL
	} else {
		path := filepath.Join(m.dir, node+".sock")
		s, err := peer.ListenUnix(context.Background(), path, func(ctx context.Context, r peer.Request) ([]byte, error) {
			m.mu.Lock()
			p := m.peers[node]
			m.mu.Unlock()
			h, err := NewPeerHandler(PeerHandlerConfig{NodeID: node, Inbox: p.in, Outbox: p.out})
			if err != nil {
				return nil, err
			}
			return h(ctx, r)
		}, nil)
		if err != nil {
			m.t.Fatal(err)
		}
		m.t.Cleanup(func() { s.Close() })
		m.addresses[node] = path
	}
}
func (m *matrixTransport) Send(ctx context.Context, dest string, b Batch) (BatchResult, error) {
	source := ""
	if len(b.Envelopes) > 0 {
		source = b.Envelopes[0].MessageID.SourceNodeID
	} else if len(b.Receipts) > 0 {
		source = b.Receipts[0].ReceiverNodeID
	} else {
		return BatchResult{}, nil
	}
	m.mu.Lock()
	addr := m.addresses[dest]
	m.mu.Unlock()
	if addr == "" {
		return BatchResult{}, errors.New("test peer unavailable")
	}
	if m.mode == "http" {
		t, err := NewHTTPTransport(HTTPTransportConfig{NodeID: source, AuthToken: "matrix", PeerProvider: state.NewStaticPeerProvider([]string{addr}), PeerIdentity: func(string) string { return dest }})
		if err != nil {
			return BatchResult{}, err
		}
		return t.Send(ctx, dest, b)
	}
	transport := &matrixSocket{Client: peer.NewSocketClient(addr), source: source}
	t, err := NewPeerTransport(PeerTransportConfig{NodeID: source, Service: "delivery", Transport: transport, PeerProvider: state.NewStaticPeerProvider([]string{dest})})
	if err != nil {
		return BatchResult{}, err
	}
	return t.Send(ctx, dest, b)
}

type matrixSocket struct {
	*peer.Client
	source string
}

func (m *matrixSocket) Message(ctx context.Context, node, service string, class peer.Class, data []byte) ([]byte, error) {
	return m.Client.Call(ctx, peer.Request{Node: node, Source: m.source, Service: service, Class: class, Data: data})
}
