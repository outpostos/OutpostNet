package tunnel

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
	"github.com/quic-go/quic-go"
)

// Client is a single-connection QUIC tunnel client that dials a tunnel server
// and opens service streams. It does not reconnect (see ManagedClient) and does
// not listen locally: stable local entries are the Service layer's job
// (pkg/service Entry).
type Client struct {
	cfg    ClientConfig
	conn   *quic.Conn
	logger *slog.Logger
	mu     sync.Mutex
}

// NewClient creates a new tunnel client.
func NewClient(cfg ClientConfig, logger *slog.Logger) *Client {
	if logger == nil {
		logger = slog.Default()
	}
	return &Client{
		cfg:    cfg,
		logger: logger,
	}
}

// Connect establishes the QUIC connection to the tunnel server.
// With Identity or a token, it completes the auth handshake before returning.
func (c *Client) Connect(ctx context.Context) error {
	conn, err := dialAndAuth(ctx, c.cfg)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.conn = conn
	c.mu.Unlock()

	c.logger.Info("connected to tunnel server", "addr", c.cfg.ServerAddr)
	return nil
}

// dialAndAuth dials the tunnel server and, if Identity or a token is configured,
// performs the client-side auth handshake before returning the connection.
// The connection is closed and an error returned on any failure.
func dialAndAuth(ctx context.Context, cfg ClientConfig) (*quic.Conn, error) {
	conn, err := Dial(ctx, cfg)
	if err != nil {
		return nil, err
	}

	if cfg.Identity != nil {
		peerID, err := tlsutil.NodeID(conn.ConnectionState().TLS.PeerCertificates[0])
		if err != nil || (cfg.ExpectedPeerID != "" && peerID != cfg.ExpectedPeerID) {
			cfg.Identity.RejectClaim()
			conn.CloseWithError(1, "peer identity mismatch")
			return nil, fmt.Errorf("tunnel peer certificate identity mismatch")
		}
	}
	if cfg.Token == "" && cfg.Identity == nil {
		return conn, nil
	}

	authCtx, cancel := context.WithTimeout(ctx, authHandshakeTimeout*time.Second)
	defer cancel()
	// Auth reads/writes use stream deadlines. Cancellation must also interrupt
	// them immediately, including Close during a managed client's first auth.
	stop := context.AfterFunc(authCtx, func() { _ = conn.CloseWithError(0, "authentication cancelled") })
	defer stop()

	stream, err := conn.OpenStreamSync(authCtx)
	if err != nil {
		conn.CloseWithError(1, "auth failed")
		return nil, fmt.Errorf("open auth stream: %w", err)
	}
	defer stream.Close()

	deadline := time.Now().Add(authHandshakeTimeout * time.Second)
	stream.SetReadDeadline(deadline)
	stream.SetWriteDeadline(deadline)

	if err := writeAuthToken(stream, cfg.Token); err != nil {
		conn.CloseWithError(1, "auth failed")
		return nil, fmt.Errorf("write auth token: %w", err)
	}
	nodeID := cfg.NodeID
	if cfg.Identity != nil && nodeID == "" {
		nodeID = cfg.Identity.NodeID()
	}
	if nodeID != "" {
		if err := writePeerHello(stream, nodeID); err != nil {
			conn.CloseWithError(1, "auth failed")
			return nil, err
		}
	}

	// Finish the declaration so the acceptor can reject an absent claim.
	stream.Close()
	resp := make([]byte, 1)
	if _, err := io.ReadFull(stream, resp); err != nil {
		conn.CloseWithError(1, "auth failed")
		return nil, fmt.Errorf("read auth response: %w", err)
	}

	if resp[0] != authOK {
		conn.CloseWithError(1, "auth failed")
		return nil, fmt.Errorf("tunnel auth: server rejected authentication")
	}

	return conn, nil
}

// OpenServiceStream opens a new QUIC stream and sends the ServiceHeader.
// The returned stream is ready for bidirectional data transfer.
func (c *Client) OpenServiceStream(ctx context.Context, serviceName string) (*quic.Stream, error) {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()

	if conn == nil {
		return nil, net.ErrClosed
	}

	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}

	if err := WriteServiceHeader(stream, serviceName); err != nil {
		stream.Close()
		return nil, err
	}

	return stream, nil
}

// Close closes the client connection.
func (c *Client) Close() error {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()

	if conn != nil {
		return conn.CloseWithError(0, "client closing")
	}
	return nil
}
