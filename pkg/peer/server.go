package peer

import (
	"context"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"time"
)

// Server closes active calls and cancels host handlers on agent shutdown.
type Server struct {
	ln            net.Listener
	cancel        context.CancelFunc
	mu            sync.Mutex
	conns         map[net.Conn]bool
	closed        bool
	egress        *Scheduler
	budget        EgressConfig
	borrowPayload bool
}

// Serve binds authentication to each accepted connection before decoding claims.
// authenticate returns the certificate source, or empty for a trusted local socket.
func Serve(ctx context.Context, ln net.Listener, authenticate func(context.Context, net.Conn) (string, error), message MessageHandler, stream StreamHandler, schedulers ...*Scheduler) *Server {
	budget := EgressConfig{}
	if len(schedulers) > 0 && schedulers[0] != nil {
		budget = schedulers[0].cfg
	}
	return serve(ctx, ln, authenticate, message, stream, false, budget, schedulers...)
}
func serve(ctx context.Context, ln net.Listener, authenticate func(context.Context, net.Conn) (string, error), message MessageHandler, stream StreamHandler, borrowPayload bool, budget EgressConfig, schedulers ...*Scheduler) *Server {
	ctx, cancel := context.WithCancel(ctx)
	s := &Server{ln: ln, cancel: cancel, conns: map[net.Conn]bool{}, borrowPayload: borrowPayload, budget: budget}
	if len(schedulers) > 0 {
		s.egress = schedulers[0]
	}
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
			// Let an accepted control request run before accepting another page.
			runtime.Gosched()
		}
	}()
	return s
}

// ListenUnix refuses to replace an existing path. Operators remove a stale socket
// only after confirming the old process is dead. Parent directory permissions
// must restrict access to trusted local platform hosts.
func ListenUnix(ctx context.Context, path string, message MessageHandler, stream StreamHandler) (*Server, error) {
	return listenUnix(ctx, path, message, stream, false, EgressConfig{})
}

// ListenUnixProxy forwards calls to an agent-owned transport. Request payloads
// are borrowed until forwarding and response writing finish, then reused. Target
// must consume Message input before returning, or copy anything it retains.
// Generic ListenUnix handlers continue receiving owned request payloads.
func ListenUnixProxy(ctx context.Context, path string, target PeerTransport) (*Server, error) {
	budget := EgressConfig{}
	if t, ok := target.(interface{ exchangeBudget() EgressConfig }); ok {
		budget = t.exchangeBudget()
	}
	return listenUnix(ctx, path, func(ctx context.Context, r Request) ([]byte, error) {
		return target.Message(ctx, r.Node, r.Service, r.Class, r.Data)
	}, func(ctx context.Context, r Request) (io.ReadWriteCloser, error) {
		return target.OpenStream(ctx, r.Node, r.Service, r.Class)
	}, true, budget)
}
func listenUnix(ctx context.Context, path string, message MessageHandler, stream StreamHandler, borrow bool, budget EgressConfig) (*Server, error) {
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0600); err != nil {
		ln.Close()
		return nil, err
	}
	return serve(ctx, ln, nil, message, stream, borrow, budget), nil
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
	original := c
	defer func() { c.Close(); s.mu.Lock(); delete(s.conns, original); s.mu.Unlock() }()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watch := watchExchange(ctx, s.budget, P2)
	defer watch.close()
	stopClose := context.AfterFunc(watch.ctx, func() { original.Close() })
	defer stopClose()
	ctx = watch.ctx
	source := ""
	var err error
	if auth != nil {
		source, err = auth(ctx, c)
		if err != nil {
			return
		}
	}
	c = &progressConn{Conn: c, watch: watch}
	var r Request
	var reader io.Reader = c
	if observe, _ := ctx.Value(flowObserverKey{}).(func(FlowEvent)); observe != nil {
		reader = &flowReader{Reader: c, bind: func(v any) *flowTrace {
			r := v.(*Request)
			node := source
			if node == "" {
				node = r.Source
			}
			return newFlow(ctx, node, r.Service, r.Class, "request", r.Flow)
		}}
	}
	release, err := readFrameBorrowed(reader, &r, s.borrowPayload)
	if release != nil {
		defer release()
	}
	if err != nil {
		return
	}
	if source != "" {
		r.Source = source
	}
	if r.Node == "" || r.Service == "" || r.Class > P3 {
		_ = writeFrame(c, response{Error: "invalid peer request"})
		return
	}
	if c, ok := original.(interface{ setReplyClass(Class) }); ok {
		c.setReplyClass(ReplyClass(r))
	}
	if observe, _ := ctx.Value(flowObserverKey{}).(func(FlowEvent)); observe != nil {
		ctx = context.WithValue(ctx, flowTraceKey{}, newFlow(ctx, r.Source, r.Service, ReplyClass(r), "reply", r.Flow))
	}
	if s.egress != nil {
		class := ReplyClass(r)
		var writer io.ReadWriteCloser
		if r.Stream {
			writer = s.egress.Wrap(ctx, r.Source, r.Service, class, c)
		} else {
			writer = s.egress.wrapFrame(ctx, r.Source, r.Service, class, c, false)
		}
		c = &scheduledConn{Conn: c, writer: writer}
	}
	var sendMu sync.Mutex
	send := func(v response) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		err := writeFrame(c, v)
		if err == nil && s.egress != nil && !v.Progress {
			s.egress.MessageSent(r.Source, ReplyClass(r))
		}
		return err
	}
	if s.borrowPayload && r.Progress {
		limits := exchangeTimeouts(s.budget, r.Class)
		watch.configure(limits)
		// Socket clients already use these defaults. A redundant policy
		// frame adds local IO before dispatch and wakes the caller early.
		// Explicit agent policies still propagate before downstream work.
		if limits != exchangeTimeouts(EgressConfig{}, r.Class) {
			if send(response{Progress: true, Timeouts: &limits}) != nil {
				return
			}
		}
	}
	// Proxy progress describes bytes on this call's downstream connection.
	// It never acknowledges admission, persistence, or unrelated keepalives.
	ctx, stopProgress := forwardProgress(ctx, r.Progress, watch, send)
	defer stopProgress()
	// A disconnected caller must cancel a blocked remote host too. While the
	// handler runs, no further input is legal for the message shape.
	if !r.Stream {
		go func() { var b [1]byte; _, _ = c.Read(b[:]); cancel() }()
		if message == nil {
			err = ErrUnsupported
		} else {
			var data []byte
			data, err = message(ctx, r)
			stopProgress()
			if err == nil {
				_ = send(response{Data: data})
				return
			}
		}
		_ = send(response{Error: err.Error()})
		return
	}
	if stream == nil {
		err = ErrUnsupported
		_ = send(response{Error: err.Error()})
		return
	}
	downstream, err := stream(ctx, r)
	stopProgress()
	if err != nil {
		_ = send(response{Error: err.Error()})
		return
	}
	defer downstream.Close()
	if send(response{}) != nil {
		return
	}
	watch.stopIdle()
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
