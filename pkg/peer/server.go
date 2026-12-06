package peer

import (
	"context"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

// Server closes active calls and cancels host handlers on agent shutdown.
type Server struct {
	ln     net.Listener
	cancel context.CancelFunc
	mu     sync.Mutex
	conns  map[net.Conn]bool
	closed bool
}

// Serve binds authentication to each accepted connection before decoding claims.
// authenticate returns the certificate source, or empty for a trusted local socket.
func Serve(ctx context.Context, ln net.Listener, authenticate func(context.Context, net.Conn) (string, error), message MessageHandler, stream StreamHandler) *Server {
	ctx, cancel := context.WithCancel(ctx)
	s := &Server{ln: ln, cancel: cancel, conns: map[net.Conn]bool{}}
	go func() { <-ctx.Done(); s.Close() }()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				conn.Close()
				return
			}
			s.conns[conn] = true
			s.mu.Unlock()
			go s.handle(ctx, conn, authenticate, message, stream)
		}
	}()
	return s
}

// ListenUnix refuses to replace an existing path. Operators remove a stale socket
// only after confirming the old process is dead. Parent directory permissions
// must restrict access to trusted local platform hosts.
func ListenUnix(ctx context.Context, path string, message MessageHandler, stream StreamHandler) (*Server, error) {
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0600); err != nil {
		ln.Close()
		return nil, err
	}
	return Serve(ctx, ln, nil, message, stream), nil
}
func (s *Server) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.cancel()
	err := s.ln.Close()
	for c := range s.conns {
		c.Close()
	}
	return err
}
func (s *Server) handle(ctx context.Context, c net.Conn, auth func(context.Context, net.Conn) (string, error), message MessageHandler, stream StreamHandler) {
	defer func() { c.Close(); s.mu.Lock(); delete(s.conns, c); s.mu.Unlock() }()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	source := ""
	var err error
	if auth != nil {
		source, err = auth(ctx, c)
		if err != nil {
			return
		}
	}
	var r Request
	if readFrame(c, &r) != nil {
		return
	}
	if source != "" {
		r.Source = source
	}
	if r.Node == "" || r.Service == "" || r.Class > P3 {
		_ = writeFrame(c, response{Error: "invalid peer request"})
		return
	}
	// A disconnected caller must cancel a blocked remote host too. While the
	// handler runs, no further input is legal for the message shape.
	if !r.Stream {
		go func() { var b [1]byte; _, _ = c.Read(b[:]); cancel() }()
		if message == nil {
			err = ErrUnsupported
		} else {
			var data []byte
			data, err = message(ctx, r)
			if err == nil {
				_ = writeFrame(c, response{Data: data})
				return
			}
		}
		_ = writeFrame(c, response{Error: err.Error()})
		return
	}
	if stream == nil {
		err = ErrUnsupported
		_ = writeFrame(c, response{Error: err.Error()})
		return
	}
	downstream, err := stream(ctx, r)
	if err != nil {
		_ = writeFrame(c, response{Error: err.Error()})
		return
	}
	defer downstream.Close()
	if writeFrame(c, response{}) != nil {
		return
	}
	_ = c.SetDeadline(time.Time{})
	Relay(ctx, c, downstream)
}

// Relay copies an opaque stream in both directions until either direction ends.
func Relay(ctx context.Context, a, b io.ReadWriteCloser) {
	stop := context.AfterFunc(ctx, func() { a.Close(); b.Close() })
	defer stop()
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(a, b); done <- struct{}{} }()
	go func() { _, _ = io.Copy(b, a); done <- struct{}{} }()
	<-done
	a.Close()
	b.Close()
	<-done
}
