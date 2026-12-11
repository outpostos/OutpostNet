package delivery

import (
	"encoding/json"
	"errors"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
)

type PeerTransportConfig struct {
	// CategoryClasses fixes traffic kinds, independently of per-envelope Priority.
	CategoryClasses                   map[string]peer.Class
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
	classes := make(map[string]peer.Class, len(cfg.CategoryClasses))
	for category, class := range cfg.CategoryClasses {
		if category == "" || class > peer.P3 {
			return nil, errors.New("invalid delivery category class")
		}
		classes[category] = class
	}
	group := peer.NewHTTPPeerGroup(cfg.NodeID, nil)
	if cfg.PeerProvider != nil {
		group.SetPeers(cfg.PeerProvider.Peers)
	}
	t, err := NewHTTPTransport(HTTPTransportConfig{NodeID: cfg.NodeID, AuthToken: peer.InternalHTTPToken, PeerProvider: cfg.PeerProvider, PeerIdentity: func(node string) string { return node }, MaxRequestBytes: cfg.MaxRequestBytes, MaxResponseBytes: cfg.MaxResponseBytes, Client: peer.HTTPClientClassifiedGroup(cfg.Transport, cfg.Service, func(_ string, data []byte) peer.Class {
		var req httpBatchRequest
		if json.Unmarshal(data, &req) != nil {
			return peer.P1
		}
		class := peer.P3
		if len(req.Batch.Receipts) > 0 {
			class = peer.P1
		}
		for _, envelope := range req.Batch.Envelopes {
			c, ok := classes[envelope.Category]
			if !ok {
				c = peer.P2
			}
			if c < class {
				class = c
			}
		}
		return class
	}, group)})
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
