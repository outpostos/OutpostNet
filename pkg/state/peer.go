package state

import (
	"errors"
	"github.com/outpostos/OutpostNet/pkg/peer"
)

type PeerSyncerConfig struct {
	NodeID                            string
	Service                           string
	Transport                         peer.PeerTransport
	PolicyID                          string
	MaxRequestBytes, MaxResponseBytes int64
}

// PeerSyncer reuses protocol 4.0 codecs, page limits and response validation.
// Peer addresses in GossipEngine are authenticated node IDs in this mode.
type PeerSyncer struct{ *HTTPSyncer }

func NewPeerSyncer(cfg PeerSyncerConfig) (*PeerSyncer, error) {
	if cfg.Transport == nil || !cfg.Transport.Shapes().Messages || cfg.Service == "" {
		return nil, errors.New("state peer transport requires messages and service")
	}
	s, err := NewHTTPSyncer(HTTPSyncerConfig{NodeID: cfg.NodeID, AuthToken: peer.InternalHTTPToken, PolicyID: cfg.PolicyID, MaxRequestBytes: cfg.MaxRequestBytes, MaxResponseBytes: cfg.MaxResponseBytes, Client: peer.HTTPClient(cfg.Transport, cfg.Service, func(path string) peer.Class {
		if path == PushPath {
			return peer.P1
		}
		return peer.P2
	})})
	if err != nil {
		return nil, err
	}
	s.peerURL = peer.PeerURL
	return &PeerSyncer{s}, nil
}

type PeerHandlerConfig struct {
	NodeID          string
	Engine          *GossipEngine
	MaxRequestBytes int64
}

// NewPeerHandler is served on a host Unix socket accessible only to its agent.
func NewPeerHandler(cfg PeerHandlerConfig) (peer.MessageHandler, error) {
	if cfg.Engine == nil || cfg.Engine.nodeID != cfg.NodeID {
		return nil, errors.New("peer state engine identity mismatch")
	}
	h, err := NewHTTPHandler(HTTPHandlerConfig{NodeID: cfg.NodeID, Engine: cfg.Engine, AuthToken: peer.InternalHTTPToken, MaxRequestBytes: cfg.MaxRequestBytes})
	if err != nil {
		return nil, err
	}
	return peer.HTTPHandler(h), nil
}
