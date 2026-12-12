package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"

	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/tunnel"
)

// startPeerTransport installs one reserved export on the existing tunnel and
// one protected local socket. Endpoints are host-owned Unix sockets; the agent
// forwards responses unchanged and owns no durable message state.
func (a *Agent) startPeerTransport(ctx context.Context) (func(), error) {
	cfg := a.cfg.PeerTransport
	if cfg.SocketPath == "" {
		return func() {}, nil
	}
	tm := a.tunnels
	if tm == nil || tm.identity == nil {
		return nil, errors.New("peer transport requires certificate tunnels")
	}
	peerCtx := ctx
	if os.Getenv("OUTPOSTNET_PEER_FLOW_TRACE") == "1" {
		peerCtx = peer.WithFlowObserver(ctx, func(e peer.FlowEvent) {
			data, _ := json.Marshal(e)
			a.logger.Info("peer flow", "node_id", a.cfg.NodeID, "event", string(data))
		})
	}
	transport, err := peer.NewResidentTransport(peerCtx, tm.identity, func(ctx context.Context, node, service string) (io.ReadWriteCloser, error) {
		if forward, reply, ok := peer.RouteClasses(ctx); ok {
			ctx = tunnel.WithClasses(ctx, uint8(forward), uint8(reply))
		}
		if region, ok := cfg.Routes[node]; ok {
			return tm.OpenRegionStream(ctx, region, service)
		}
		// Static tunnels learn an authenticated node identity during QUIC
		// setup even without an explicit node-to-region route. Reuse that
		// exact identity/path for background resident establishment too.
		for _, link := range tm.PeerLinks() {
			if link.NodeID != "" {
				continue
			}
			if client, ok := tm.RegionClient(link.Region); ok && client.PeerNodeID() == node {
				return tm.OpenRegionStream(ctx, link.Region, service)
			}
		}
		return tm.OpenPeerStream(ctx, node, service)
	}, func() map[string]bool { return a.residentPeers() }, func(sample peer.ConnectionSample) { a.metrics.ObservePeerConnection(sample) })
	if err != nil {
		return nil, err
	}
	transport.Egress = tm.egress
	tm.mu.Lock()
	tm.peerConnections = transport
	tm.mu.Unlock()
	remote, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		transport.Close()
		return nil, err
	}
	destination := peer.ServeResidentTunnel(peerCtx, remote, transport, func(ctx context.Context, r peer.Request) ([]byte, error) {
		path := cfg.Endpoints[r.Service]
		if path == "" {
			return nil, errors.New("peer host endpoint unavailable")
		}
		return peer.NewSocketClient(path).Call(ctx, r)
	}, func(ctx context.Context, r peer.Request) (io.ReadWriteCloser, error) {
		path := cfg.Endpoints[r.Service]
		if path == "" {
			return nil, errors.New("peer stream endpoint unavailable")
		}
		return peer.NewSocketClient(path).Connect(ctx, r)
	}, tm.egress)
	for _, srv := range tm.Servers() {
		srv.AddRoute(peer.TunnelService(a.cfg.NodeID), remote.Addr().String())
	}
	socket, err := peer.ListenUnixProxy(ctx, cfg.SocketPath, transport)
	if err != nil {
		transport.Close()
		destination.Close()
		return nil, err
	}
	return func() { socket.Close(); transport.Close(); destination.Close() }, nil
}

// Reconcile configured routes, dynamic membership and accepted authenticated
// reverse links independently of requests. A configured region is not a node ID.
func (a *Agent) residentPeers() map[string]bool {
	peers := map[string]bool{}
	tm := a.tunnels
	for node, region := range a.cfg.PeerTransport.Routes {
		client, ok := tm.RegionClient(region)
		peers[node] = ok && client.Status().State == tunnel.StateConnected
	}
	for _, link := range tm.PeerLinks() {
		if link.NodeID != "" {
			peers[link.NodeID] = link.Status.State == tunnel.StateConnected
		}
		if client, ok := tm.RegionClient(link.Region); ok && client.PeerNodeID() != "" {
			peers[client.PeerNodeID()] = link.Status.State == tunnel.StateConnected
		}
	}
	for _, node := range tm.AcceptedPeers() {
		peers[node] = true
	}
	return peers
}
