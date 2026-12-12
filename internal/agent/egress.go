package agent

import (
	"context"
	"io"
	"strings"

	"github.com/outpostos/OutpostNet/pkg/peer"
)

func (tm *TunnelManager) EgressSamples() []peer.EgressSample {
	tm.mu.Lock()
	s := tm.egress
	tm.mu.Unlock()
	if s == nil {
		return nil
	}
	return s.Samples()
}

// Reserved peer streams are scheduled at the framed transport, where Class
// is known; wrapping their opaque TLS again would charge and queue them twice.
func (tm *TunnelManager) scheduleTunnel(ctx context.Context, node, service string, rw io.ReadWriteCloser) io.ReadWriteCloser {
	if strings.HasPrefix(service, "outpost.peer.") {
		return rw
	}
	tm.mu.Lock()
	s := tm.egress
	tm.mu.Unlock()
	if s == nil {
		return rw
	}
	class := peer.P2
	if c, ok := tm.cfg.Egress.ServiceClasses[service]; ok {
		class = c
	}
	if node == "" {
		node = "legacy-unidentified"
	}
	s.MessageSent(node, class) // One stream opening, not each Write call.
	// Legacy open contexts govern setup only; callers cancel them once the
	// stream is established. Close or agent shutdown owns the data lifetime.
	return s.Wrap(context.Background(), node, service, class, rw)
}

func (tm *TunnelManager) PeerConnectionSamples() []peer.ConnectionSample {
	tm.mu.Lock()
	transport := tm.peerConnections
	listeningAt := tm.peerListeningAt
	tm.mu.Unlock()
	if transport == nil {
		return nil
	}
	samples := transport.Samples()
	for i := range samples {
		samples[i].AgentListeningAt = listeningAt
	}
	return samples
}
