package peer

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

type sourceConn struct {
	net.Conn
	source string
}
type residentListener struct {
	net.Listener
	pool     *ResidentTransport
	ctx      context.Context
	cancel   context.CancelFunc
	incoming chan net.Conn
	once     sync.Once
}

func (l *residentListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.pool.incoming:
		return c, nil
	case <-l.ctx.Done():
		return nil, net.ErrClosed
	}
}
func (l *residentListener) Close() error {
	var err error
	l.once.Do(func() { l.cancel(); err = l.Listener.Close() })
	return err
}

// ServeResidentTunnel binds every logical stream to the original inner TLS
// certificate, including reverse calls. The host sees no session metadata.
func ServeResidentTunnel(ctx context.Context, ln net.Listener, pool *ResidentTransport, message MessageHandler, stream StreamHandler, scheduler *Scheduler) *Server {
	ctx, cancel := context.WithCancel(ctx)
	listener := &residentListener{Listener: ln, pool: pool, ctx: ctx, cancel: cancel, incoming: make(chan net.Conn)}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go listener.session(c)
		}
	}()
	return Serve(ctx, listener, func(_ context.Context, c net.Conn) (string, error) { return c.(*sourceConn).source, nil }, func(ctx context.Context, r Request) ([]byte, error) {
		if r.Node != pool.identity.NodeID() {
			pool.identity.RejectClaim()
			return nil, errors.New("peer destination mismatch")
		}
		if message == nil {
			return nil, ErrUnsupported
		}
		return message(ctx, r)
	}, func(ctx context.Context, r Request) (io.ReadWriteCloser, error) {
		if r.Node != pool.identity.NodeID() {
			pool.identity.RejectClaim()
			return nil, errors.New("peer destination mismatch")
		}
		if stream == nil {
			return nil, ErrUnsupported
		}
		return stream(ctx, r)
	}, scheduler)
}
func (l *residentListener) session(raw net.Conn) {
	defer raw.Close()
	stop := context.AfterFunc(l.ctx, func() { raw.Close() })
	defer stop()
	_ = raw.SetDeadline(time.Now().Add(2 * time.Second))
	var magic [4]byte
	if _, err := io.ReadFull(raw, magic[:]); err != nil || string(magic[:]) != ResidentMagic {
		return
	}
	start := time.Now()
	resident, source, err := newResidentSession(l.ctx, raw, l.pool.identity, "", true)
	if err != nil {
		return
	}
	defer resident.session.Close()
	// Only the smaller identity establishes a session, preventing duplicate
	// resident connections when both membership views learn the same link.
	if source >= l.pool.identity.NodeID() {
		return
	}
	known := l.pool.known()
	l.pool.reconcile(known)
	l.pool.mu.Lock()
	p := l.pool.entry(source)
	if _, explicit := known[source]; !explicit {
		// A relayed source has no local outer route-selection event. Record
		// when the inbound authenticated path was first observed instead.
		p.since = start
		p.stats.PathUsableAt = start
		p.stats.Route = "inbound"
		p.stats.RouteSelectedAt = time.Time{}
	}
	l.pool.install(p, resident, time.Since(start))
	p.inbound = true
	sample := p.stats
	l.pool.mu.Unlock()
	if l.pool.observe != nil {
		l.pool.observe(sample)
	}
	l.pool.acceptSession(resident, source)
}
func (c *sourceConn) setReplyClass(class Class) {
	if v, ok := c.Conn.(interface{ setReplyClass(Class) }); ok {
		v.setReplyClass(class)
	}
}
