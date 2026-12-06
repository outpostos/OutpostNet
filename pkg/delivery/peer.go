package delivery

import (
	"errors"
	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

type PeerTransportConfig struct {
	NodeID, Service                   string
	Transport                         peer.PeerTransport
	PeerProvider                      state.PeerProvider
	MaxRequestBytes, MaxResponseBytes int64
}

// PeerTransport addresses routable node IDs, retaining durable Inbox/Outbox
// validation, paging, deduplication and end-to-end acknowledgement semantics.
type PeerTransport struct{ *HTTPTransport }

func NewPeerTransport(cfg PeerTransportConfig) (*PeerTransport, error) {
	if cfg.Transport == nil || !cfg.Transport.Shapes().Messages || cfg.Service == "" {
		return nil, errors.New("delivery peer transport requires messages and service")
	}
	t, err := NewHTTPTransport(HTTPTransportConfig{NodeID: cfg.NodeID, AuthToken: peer.InternalHTTPToken, PeerProvider: cfg.PeerProvider, PeerIdentity: func(node string) string { return node }, MaxRequestBytes: cfg.MaxRequestBytes, MaxResponseBytes: cfg.MaxResponseBytes, Client: peer.HTTPClient(cfg.Transport, cfg.Service, func(string) peer.Class { return peer.P1 })})
	if err != nil {
		return nil, err
	}
	t.peerURL = peer.PeerURL
	return &PeerTransport{t}, nil
}

type PeerHandlerConfig struct {
	NodeID                            string
	Inbox                             *Inbox
	Outbox                            *Outbox
	MaxRequestBytes, MaxResponseBytes int64
}

func NewPeerHandler(cfg PeerHandlerConfig) (peer.MessageHandler, error) {
	h, err := NewHTTPHandler(HTTPHandlerConfig{NodeID: cfg.NodeID, Inbox: cfg.Inbox, Outbox: cfg.Outbox, MaxRequestBytes: cfg.MaxRequestBytes, MaxResponseBytes: cfg.MaxResponseBytes, AuthToken: peer.InternalHTTPToken})
	if err != nil {
		return nil, err
	}
	return peer.HTTPHandler(h), nil
}
