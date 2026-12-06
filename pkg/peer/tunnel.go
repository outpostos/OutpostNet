package peer

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"time"

	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
	"github.com/quic-go/quic-go"
)

// TunnelService is the reserved tunnel route for a destination agent. Existing
// relay rules forward this opaque service exactly like other tunnel services.
func TunnelService(node string) string { return "outpost.peer." + node }

type StreamOpener func(context.Context, string, string) (io.ReadWriteCloser, error)

// NewTunnelTransport reuses established QUIC/relay streams. Inner mutual TLS
// authenticates the original source and final destination across every relay.
// The relay never terminates this TLS session or synthesizes a response.
func NewTunnelTransport(id *tlsutil.Identity, open StreamOpener) (*Client, error) {
	if id == nil || open == nil {
		return nil, errors.New("peer tunnel requires identity and opener")
	}
	return &Client{Dial: func(ctx context.Context, node string) (net.Conn, error) {
		rw, err := open(ctx, node, TunnelService(node))
		if err != nil {
			return nil, err
		}
		raw := &streamConn{ReadWriteCloser: rw}
		conn := tls.Client(raw, id.TLSConfig(false))
		stop := context.AfterFunc(ctx, func() { raw.Close() })
		defer stop()
		_ = raw.SetDeadline(time.Now().Add(30 * time.Second))
		if err = conn.HandshakeContext(ctx); err != nil {
			raw.Close()
			return nil, err
		}
		state := conn.ConnectionState()
		got, err := tlsutil.NodeID(state.PeerCertificates[0])
		if err != nil || got != node {
			id.RejectClaim()
			raw.Close()
			return nil, errors.New("peer destination certificate mismatch")
		}
		_ = raw.SetDeadline(time.Time{})
		return conn, nil
	}}, nil
}

// ServeTunnel serves the final destination of a routed tunnel. Node credentials
// are mandatory even when the outer tunnel used legacy authentication.
func ServeTunnel(ctx context.Context, ln net.Listener, id *tlsutil.Identity, message MessageHandler, stream StreamHandler, schedulers ...*Scheduler) (*Server, error) {
	if id == nil {
		return nil, errors.New("peer listener requires identity")
	}
	wrapMessage := func(ctx context.Context, r Request) ([]byte, error) {
		if r.Node != id.NodeID() {
			id.RejectClaim()
			return nil, errors.New("peer destination mismatch")
		}
		if message == nil {
			return nil, ErrUnsupported
		}
		return message(ctx, r)
	}
	wrapStream := func(ctx context.Context, r Request) (io.ReadWriteCloser, error) {
		if r.Node != id.NodeID() {
			id.RejectClaim()
			return nil, errors.New("peer destination mismatch")
		}
		if stream == nil {
			return nil, ErrUnsupported
		}
		return stream(ctx, r)
	}
	return Serve(ctx, tls.NewListener(ln, id.TLSConfig(true)), func(ctx context.Context, c net.Conn) (string, error) {
		tc := c.(*tls.Conn)
		if err := tc.HandshakeContext(ctx); err != nil {
			return "", err
		}
		return tlsutil.NodeID(tc.ConnectionState().PeerCertificates[0])
	}, wrapMessage, wrapStream, schedulers...), nil
}

type streamConn struct{ io.ReadWriteCloser }

func (c *streamConn) Close() error {
	if q, ok := c.ReadWriteCloser.(interface{ CancelRead(quic.StreamErrorCode) }); ok {
		q.CancelRead(0)
	}
	return c.ReadWriteCloser.Close()
}
func (c *streamConn) LocalAddr() net.Addr  { return streamAddr("local") }
func (c *streamConn) RemoteAddr() net.Addr { return streamAddr("peer") }
func (c *streamConn) SetDeadline(t time.Time) error {
	if d, ok := c.ReadWriteCloser.(interface{ SetDeadline(time.Time) error }); ok {
		return d.SetDeadline(t)
	}
	return nil
}
func (c *streamConn) SetReadDeadline(t time.Time) error {
	if d, ok := c.ReadWriteCloser.(interface{ SetReadDeadline(time.Time) error }); ok {
		return d.SetReadDeadline(t)
	}
	return nil
}
func (c *streamConn) SetWriteDeadline(t time.Time) error {
	if d, ok := c.ReadWriteCloser.(interface{ SetWriteDeadline(time.Time) error }); ok {
		return d.SetWriteDeadline(t)
	}
	return nil
}

type streamAddr string

func (a streamAddr) Network() string { return "quic" }
func (a streamAddr) String() string  { return string(a) }
