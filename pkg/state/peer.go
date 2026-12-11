package state

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

type PeerSyncerConfig struct {
	// KeyClasses fixes key-area/type prefixes at host construction. Default P2.
	KeyClasses map[string]peer.Class
	NodeID     string
	Service    string
	Transport  peer.PeerTransport
	// PeerProvider must include disconnected configured members. GossipEngine
	// supplies its provider automatically when this field is nil.
	PeerProvider                      PeerProvider
	PolicyID                          string
	MaxRequestBytes, MaxResponseBytes int64
}

// PeerSyncer reuses protocol 4.0 codecs, page limits and response validation.
// Peer addresses in GossipEngine are authenticated node IDs in this mode.
type PeerSyncer struct {
	*HTTPSyncer
	httpGroup     *peer.HTTPPeerGroup
	explicitPeers bool
}

func NewPeerSyncer(cfg PeerSyncerConfig) (*PeerSyncer, error) {
	if cfg.Transport == nil || !cfg.Transport.Shapes().Messages || cfg.Service == "" {
		return nil, errors.New("state peer transport requires messages and service")
	}
	classes := make(map[string]peer.Class, len(cfg.KeyClasses))
	for prefix, class := range cfg.KeyClasses {
		if prefix == "" || (class != peer.P1 && class != peer.P2) {
			return nil, errors.New("state key classes must be P1 or P2 with a nonempty prefix")
		}
		classes[prefix] = class
	}
	classifyKey := func(key string) peer.Class {
		class := peer.P2
		longest := 0
		for prefix, c := range classes {
			if strings.HasPrefix(key, prefix) && len(prefix) > longest {
				longest = len(prefix)
				class = c
			}
		}
		return class
	}
	group := peer.NewHTTPPeerGroup(cfg.NodeID, nil)
	if cfg.PeerProvider != nil {
		group.SetPeers(cfg.PeerProvider.Peers)
	}
	s, err := NewHTTPSyncer(HTTPSyncerConfig{NodeID: cfg.NodeID, AuthToken: peer.InternalHTTPToken, PolicyID: cfg.PolicyID, MaxRequestBytes: cfg.MaxRequestBytes, MaxResponseBytes: cfg.MaxResponseBytes, Client: peer.HTTPClientClassifiedGroup(cfg.Transport, cfg.Service, func(path string, data []byte) peer.Class {
		if path != PushPath {
			return peer.P2
		}
		var req PushRequest
		if json.Unmarshal(data, &req) != nil {
			return peer.P2
		}
		for _, entry := range req.Entries {
			if classifyKey(entry.Key) == peer.P1 {
				return peer.P1
			}
			if entry.Manifest != nil {
				for _, member := range entry.Manifest.Members {
					if classifyKey(member.Key) == peer.P1 {
						return peer.P1
					}
				}
			}
		}
		return peer.P2
	}, group)})
	if err != nil {
		return nil, err
	}
	// The peer transport owns progress expiry and the overall cap. This
	// HTTP client is only a codec bridge; Auth.Client otherwise adds 10 s.
	s.client.Timeout = 0
	s.peerURL = peer.PeerURL
	return &PeerSyncer{HTTPSyncer: s, httpGroup: group, explicitPeers: cfg.PeerProvider != nil}, nil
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
