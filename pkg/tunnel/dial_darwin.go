package tunnel

import (
	"context"
	"net"

	"github.com/quic-go/quic-go"
)

func dialQUIC(ctx context.Context, cfg ClientConfig) (*quic.Conn, error) {
	addr, err := net.ResolveUDPAddr("udp", cfg.ServerAddr)
	if err != nil {
		return nil, err
	}
	// quic.DialAddr binds a dual-stack wildcard socket. On Darwin its ephemeral
	// port can already belong to an IPv4 socket, which then receives our replies
	// (golang/go#67226). Bind only the destination's family to avoid that overlap.
	network := "udp6"
	if addr.IP.To4() != nil {
		network = "udp4"
	}
	socket, err := net.ListenUDP(network, nil)
	if err != nil {
		return nil, err
	}
	return dialUDPSocket(ctx, cfg, socket, addr)
}

// quic.Dial owns its single-use transport, but the caller owns the UDP socket.
func dialUDPSocket(ctx context.Context, cfg ClientConfig, socket *net.UDPConn, addr *net.UDPAddr) (*quic.Conn, error) {
	conn, err := quic.Dial(ctx, socket, addr, cfg.tlsConfig(), cfg.quicConfig())
	if err != nil {
		socket.Close()
		return nil, err
	}
	context.AfterFunc(conn.Context(), func() { socket.Close() })
	return conn, nil
}
