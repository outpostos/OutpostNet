package peer

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

// muxConn labels the ciphertext produced for each yamux frame. Only yamux's
// single send loop writes here. Its pinned wire format has a 12-byte header,
// followed by a body for DATA only. Control/keepalive frames use P1.
type muxConn struct {
	net.Conn
	records   *recordConn
	classes   sync.Map
	remaining uint32
}

func (c *muxConn) Write(p []byte) (int, error) {
	if c.remaining == 0 {
		if len(p) != 12 || p[0] != 0 || p[1] > 3 {
			return 0, errors.New("invalid resident mux header")
		}
		class := P1
		if p[1] == 0 {
			c.remaining = binary.BigEndian.Uint32(p[8:])
			if v, ok := c.classes.Load(binary.BigEndian.Uint32(p[4:])); ok {
				class = v.(Class)
			}
		}
		c.records.class.Store(uint32(class))
	} else {
		if uint32(len(p)) > c.remaining {
			return 0, errors.New("invalid resident mux body")
		}
		c.remaining -= uint32(len(p))
	}
	return c.Conn.Write(p)
}

type residentSession struct {
	session *yamux.Session
	mux     *muxConn
}
type residentStream struct {
	*yamux.Stream
	mux *muxConn
}

func (c *residentStream) setReplyClass(class Class) { c.mux.classes.Store(c.StreamID(), class) }
func (c *residentStream) Close() error {
	err := c.Stream.Close()
	c.mux.classes.Delete(c.StreamID())
	return err
}
func muxConfig() *yamux.Config {
	cfg := yamux.DefaultConfig()
	cfg.KeepAliveInterval = 500 * time.Millisecond
	cfg.ConnectionWriteTimeout = 2 * time.Second
	cfg.StreamOpenTimeout = 2 * time.Second
	cfg.StreamCloseTimeout = 2 * time.Second
	cfg.LogOutput = io.Discard
	return cfg
}
func newResidentSession(ctx context.Context, raw net.Conn, id *tlsutil.Identity, node string, server bool) (*residentSession, string, error) {
	_ = raw.SetDeadline(time.Now().Add(2 * time.Second))
	records := &recordConn{Conn: raw}
	records.class.Store(uint32(P1))
	cfg := id.TLSConfig(server)
	var secure *tls.Conn
	if server {
		secure = tls.Server(records, cfg)
	} else {
		secure = tls.Client(records, cfg)
	}
	stop := context.AfterFunc(ctx, func() { raw.Close() })
	defer stop()
	if err := secure.HandshakeContext(ctx); err != nil {
		return nil, "", err
	}
	source, err := tlsutil.NodeID(secure.ConnectionState().PeerCertificates[0])
	if err != nil {
		return nil, "", err
	}
	if !server && source != node {
		id.RejectClaim()
		return nil, "", errors.New("peer destination certificate mismatch")
	}
	_ = raw.SetDeadline(time.Time{})
	mux := &muxConn{Conn: secure, records: records}
	var session *yamux.Session
	if server {
		session, err = yamux.Server(mux, muxConfig())
	} else {
		session, err = yamux.Client(mux, muxConfig())
	}
	if err != nil {
		return nil, "", err
	}
	return &residentSession{session, mux}, source, nil
}
