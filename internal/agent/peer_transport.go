package agent

import (
	"context"
	"errors"
	"io"
	"net"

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
	transport, err := peer.NewTunnelTransport(tm.identity, func(ctx context.Context, node, service string) (io.ReadWriteCloser, error) {
		if forward, reply, ok := peer.RouteClasses(ctx); ok {
			ctx = tunnel.WithClasses(ctx, uint8(forward), uint8(reply))
		}
		if region, ok := cfg.Routes[node]; ok {
			return tm.OpenRegionStream(ctx, region, service)
		}
		return tm.OpenPeerStream(ctx, node, service)
	})
	if err != nil {
		return nil, err
	}
	transport.Egress = tm.egress
	remote, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	destination, err := peer.ServeTunnel(ctx, remote, tm.identity, func(ctx context.Context, r peer.Request) ([]byte, error) {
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
	if err != nil {
		remote.Close()
		return nil, err
	}
	for _, srv := range tm.Servers() {
		srv.AddRoute(peer.TunnelService(a.cfg.NodeID), remote.Addr().String())
	}
	socket, err := peer.ListenUnix(ctx, cfg.SocketPath, func(ctx context.Context, r peer.Request) ([]byte, error) {
		return transport.Message(ctx, r.Node, r.Service, r.Class, r.Data)
	}, func(ctx context.Context, r peer.Request) (io.ReadWriteCloser, error) {
		return transport.OpenStream(ctx, r.Node, r.Service, r.Class)
	})
	if err != nil {
		destination.Close()
		return nil, err
	}
	return func() { socket.Close(); destination.Close() }, nil
}
