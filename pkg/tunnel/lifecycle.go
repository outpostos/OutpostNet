package tunnel

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net"
	"sync"
	"time"

	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
	"github.com/quic-go/quic-go"
)

// ConnState represents the connection state of a ManagedClient.
type ConnState int

const (
	StateDisconnected ConnState = iota
	StateConnecting
	StateConnected
	StateReconnecting
)

func (s ConnState) String() string {
	switch s {
	case StateDisconnected:
		return "disconnected"
	case StateConnecting:
		return "connecting"
	case StateConnected:
		return "connected"
	case StateReconnecting:
		return "reconnecting"
	default:
		return "unknown"
	}
}

// StateCallback is called when the connection state changes.
type StateCallback func(state ConnState)

// ManagedClientConfig extends ClientConfig with lifecycle management options.
type ManagedClientConfig struct {
	ClientConfig

	// InitialReconnectDelay is the initial delay before reconnecting. Default: 1s.
	InitialReconnectDelay time.Duration

	// MaxReconnectDelay is the maximum reconnect delay (exponential backoff cap). Default: 30s.
	MaxReconnectDelay time.Duration

	// OnStateChange is called when the connection state changes.
	OnStateChange StateCallback

	// StreamHandler, when set, serves streams the remote server opens on
	// this client's connection (reverse streams, ADR-0003 D5). It is called
	// on its own goroutine per stream and owns the stream. When nil, the
	// client does not accept streams (previous behaviour).
	StreamHandler func(ctx context.Context, stream *quic.Stream)
}

// ManagedClient wraps Client with automatic reconnection and lifecycle management.
type ManagedClient struct {
	cfg    ManagedClientConfig
	logger *slog.Logger

	mu    sync.RWMutex
	conn  *quic.Conn
	state ConnState

	// Latest failed dial/auth attempt or lost connection, for Status.
	lastError     string
	lastErrorTime time.Time

	// In-flight stream accounting for graceful shutdown. A sync.WaitGroup is
	// not usable here: streams may be opened concurrently with
	// GracefulShutdown, and WaitGroup forbids Add from zero racing with Wait.
	streamMu sync.Mutex
	inflight int
	draining bool          // set by GracefulShutdown; new streams are rejected
	drained  chan struct{} // closed once draining && inflight == 0

	// Lifecycle state, protected by mu. Close is terminal, including before
	// the initial dial or while ConnectUntilReady is backing off.
	cancel      context.CancelFunc
	closed      bool
	closedCh    chan struct{}
	pathChanged chan struct{}
	dialCancel  context.CancelFunc
	pathVersion uint64
	connectedAt time.Time
}

// NewManagedClient creates a new managed client.
func NewManagedClient(cfg ManagedClientConfig, logger *slog.Logger) *ManagedClient {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.InitialReconnectDelay == 0 {
		cfg.InitialReconnectDelay = 1 * time.Second
	}
	if cfg.MaxReconnectDelay == 0 {
		cfg.MaxReconnectDelay = 30 * time.Second
	}
	return &ManagedClient{
		cfg:         cfg,
		logger:      logger,
		state:       StateDisconnected,
		closedCh:    make(chan struct{}),
		pathChanged: make(chan struct{}, 1),
	}
}

// setState records s and delivers it to OnStateChange unless the client has
// already been closed. Every transition must go through here so a concurrent
// Close cannot be overtaken by a stale non-terminal callback: Close sets closed
// under mc.mu, so a Connect/installConnection that loses the race is dropped
// instead of emitting StateConnecting/StateConnected after StateDisconnected.
// The callback runs after the lock is released because observers may call back
// into the client (e.g. Close) from within it. Returns whether s was applied.
func (mc *ManagedClient) setState(s ConnState) bool {
	mc.mu.Lock()
	if mc.closed && s != StateDisconnected {
		mc.mu.Unlock()
		return false
	}
	mc.state = s
	mc.mu.Unlock()
	if mc.cfg.OnStateChange != nil {
		mc.cfg.OnStateChange(s)
	}
	return true
}

// ClientStatus is a read-only view of a ManagedClient for observers.
type ClientStatus struct {
	State      ConnState
	ServerAddr string
	// LastError is the latest failed dial or authentication attempt, or the
	// reason the latest connection was lost. It is kept after the client
	// reconnects; compare LastErrorTime. Empty when nothing failed yet.
	LastError     string
	LastErrorTime time.Time
	ConnectedAt   time.Time
}

// Status returns the current state, remote address and latest failure.
func (mc *ManagedClient) Status() ClientStatus {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	return ClientStatus{
		State:         mc.state,
		ServerAddr:    mc.cfg.ServerAddr,
		LastError:     mc.lastError,
		LastErrorTime: mc.lastErrorTime,
		ConnectedAt:   mc.connectedAt,
	}
}

func (mc *ManagedClient) recordError(err error) {
	if err == nil {
		return
	}
	mc.mu.Lock()
	mc.lastError = err.Error()
	mc.lastErrorTime = time.Now()
	mc.mu.Unlock()
}

// State returns the current connection state.
func (mc *ManagedClient) State() ConnState {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	return mc.state
}

// Connected reports whether the client holds a live, authenticated connection
// that OpenServiceStream can use. It is false between UpdateServerAddr clearing
// the old connection and the reconnect loop installing the new one, even though
// State may still read StateConnected during that hand-off window.
func (mc *ManagedClient) Connected() bool {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	return mc.conn != nil && mc.state == StateConnected
}

// ServerAddr returns the current remote tunnel server address.
func (mc *ManagedClient) ServerAddr() string {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	return mc.cfg.ServerAddr
}

// Connect establishes the initial connection and starts monitoring.
// It returns after the first connection is established or the context is cancelled.
func (mc *ManagedClient) Connect(ctx context.Context) error {
	return mc.connect(ctx, dialAndAuth)
}

// connect keeps the dial boundary injectable for deterministic lifecycle tests.
func (mc *ManagedClient) connect(ctx context.Context, dial func(context.Context, ClientConfig) (*quic.Conn, error)) error {
	mc.mu.Lock()
	if mc.closed {
		mc.mu.Unlock()
		return net.ErrClosed
	}
	if mc.cancel != nil {
		mc.mu.Unlock()
		return fmt.Errorf("managed client already started")
	}
	// Publish cancellation before any callback, dial or authentication can block.
	connectCtx, cancel := context.WithCancel(ctx)
	mc.cancel = cancel
	cfg := mc.cfg.ClientConfig
	mc.mu.Unlock()
	mc.setState(StateConnecting)

	conn, version, err := mc.dialCurrent(connectCtx, dial)
	if err == nil && !mc.installConnection(connectCtx, conn, version) {
		err = context.Canceled
	}
	if err != nil {
		cancel()
		mc.mu.Lock()
		mc.cancel = nil
		mc.lastError = err.Error()
		mc.lastErrorTime = time.Now()
		mc.mu.Unlock()
		mc.setState(StateDisconnected)
		return err
	}
	mc.logger.Info("managed client connected", "addr", cfg.ServerAddr)
	go mc.monitor(connectCtx)
	return nil
}

// installConnection serializes connection publication with Close. A successful
// dial can finish just as cancellation arrives; never leave that connection live.
func (mc *ManagedClient) installConnection(ctx context.Context, conn *quic.Conn, version uint64) bool {
	mc.mu.Lock()
	if mc.closed || ctx.Err() != nil || version != mc.pathVersion {
		mc.mu.Unlock()
		_ = conn.CloseWithError(0, "managed client closing")
		return false
	}
	mc.conn = conn
	mc.connectedAt = time.Now()
	mc.mu.Unlock()
	mc.serveReverseStreams(conn)
	return mc.setState(StateConnected)
}

// ConnectUntilReady retries the initial connection with the managed client's
// normal exponential backoff until it succeeds or ctx is cancelled.
func (mc *ManagedClient) ConnectUntilReady(ctx context.Context) {
	delay := mc.cfg.InitialReconnectDelay
	for {
		if err := mc.Connect(ctx); err == nil {
			return
		} else {
			mc.logger.Warn("initial connect failed, retrying", "addr", mc.ServerAddr(), "delay", delay, "error", err)
		}

		select {
		case <-ctx.Done():
			mc.setState(StateDisconnected)
			return
		case <-mc.closedCh:
			return
		case <-mc.pathChanged:
			// Path became usable again: retry immediately with a fresh
			// backoff instead of waiting out the old timer and then
			// doubling it.
			delay = mc.cfg.InitialReconnectDelay
			continue
		case <-time.After(delay):
		}

		delay = time.Duration(math.Min(
			float64(delay)*2,
			float64(mc.cfg.MaxReconnectDelay),
		))
	}
}

// monitor watches for connection failure and triggers reconnection.
func (mc *ManagedClient) monitor(ctx context.Context) {
	for {
		mc.mu.RLock()
		conn := mc.conn
		mc.mu.RUnlock()

		if conn == nil {
			// UpdateServerAddr clears the connection. It can run before this
			// monitor starts or between iterations; that still requires a redial.
			if ctx.Err() != nil {
				return
			}
			mc.reconnect(ctx)
			continue
		}

		// Wait for connection to close (context done on the connection).
		select {
		case <-ctx.Done():
			return
		case <-conn.Context().Done():
			// Connection lost.
			mc.recordError(fmt.Errorf("connection lost: %w", context.Cause(conn.Context())))
			mc.logger.Warn("connection lost, reconnecting...", "error", conn.Context().Err())
			mc.reconnect(ctx)
		}
	}
}

func (mc *ManagedClient) reconnect(ctx context.Context) {
	mc.setState(StateReconnecting)

	delay := time.Duration(0) // The loss event gets one immediate attempt.
	attempt := 0

	for {
		select {
		case <-ctx.Done():
			mc.setState(StateDisconnected)
			return
		case <-mc.pathChanged:
			delay = 0
		case <-time.After(delay):
		}

		attempt++
		mc.mu.RLock()
		cfg := mc.cfg.ClientConfig
		mc.mu.RUnlock()
		mc.logger.Info("reconnect attempt", "attempt", attempt, "delay", delay, "addr", cfg.ServerAddr)

		conn, version, err := mc.dialCurrent(ctx, dialAndAuth)
		if err != nil {
			mc.recordError(err)
			mc.logger.Error("reconnect failed", "attempt", attempt, "error", err)
			// Back off only after a failed attempt.
			if delay == 0 {
				delay = mc.cfg.InitialReconnectDelay / 2
			}
			delay = time.Duration(math.Min(
				float64(delay)*2,
				float64(mc.cfg.MaxReconnectDelay),
			))
			continue
		}

		if !mc.installConnection(ctx, conn, version) {
			if ctx.Err() != nil {
				return
			}
			continue
		}
		mc.logger.Info("reconnected", "attempt", attempt)
		return
	}
}

type sourceNodeKey struct{}

// SourceNodeID returns the authenticated source attached to an incoming stream.
func SourceNodeID(ctx context.Context) string {
	node, _ := ctx.Value(sourceNodeKey{}).(string)
	return node
}

// PeerNodeID returns the current certificate identity, or empty in legacy mode.
func (mc *ManagedClient) PeerNodeID() string {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	if mc.conn != nil && mc.cfg.Identity != nil {
		id, _ := tlsutil.NodeID(mc.conn.ConnectionState().TLS.PeerCertificates[0])
		return id
	}
	return ""
}

// serveReverseStreams accepts streams the server opens until conn closes.
func (mc *ManagedClient) serveReverseStreams(conn *quic.Conn) {
	handler := mc.cfg.StreamHandler
	if handler == nil {
		return
	}
	go func() {
		ctx := conn.Context()
		if mc.cfg.Identity != nil {
			node, _ := tlsutil.NodeID(conn.ConnectionState().TLS.PeerCertificates[0])
			ctx = context.WithValue(ctx, sourceNodeKey{}, node)
		}
		for {
			stream, err := conn.AcceptStream(ctx)
			if err != nil {
				return
			}
			go handler(ctx, stream)
		}
	}()
}

// NotifyPathUsable interrupts failed-path backoff and any obsolete dial. Call
// only for membership/link/route availability events, never for business retries.
func (mc *ManagedClient) NotifyPathUsable() {
	mc.mu.Lock()
	mc.pathVersion++
	if mc.dialCancel != nil {
		mc.dialCancel()
	}
	mc.mu.Unlock()
	select {
	case mc.pathChanged <- struct{}{}:
	default:
	}
}

// dialCurrent binds an attempt to a path version. A late result from an old
// address cannot be published after an availability event.
func (mc *ManagedClient) dialCurrent(ctx context.Context, dial func(context.Context, ClientConfig) (*quic.Conn, error)) (*quic.Conn, uint64, error) {
	mc.mu.Lock()
	cfg, version := mc.cfg.ClientConfig, mc.pathVersion
	dialCtx, cancel := context.WithCancel(ctx)
	mc.dialCancel = cancel
	mc.mu.Unlock()
	conn, err := dial(dialCtx, cfg)
	mc.mu.Lock()
	obsolete := version != mc.pathVersion || dialCtx.Err() != nil
	mc.dialCancel = nil
	mc.mu.Unlock()
	cancel()
	if obsolete {
		if conn != nil {
			conn.CloseWithError(0, "path changed")
		}
		return nil, version, context.Canceled
	}
	return conn, version, err
}

// UpdateServerAddr closes the active connection and immediately wakes the
// reconnect loop, including while it is backing off an unusable old address.
func (mc *ManagedClient) UpdateServerAddr(ctx context.Context, addr string) error {
	mc.mu.Lock()
	if mc.cfg.ServerAddr == addr {
		mc.mu.Unlock()
		return nil
	}
	oldAddr := mc.cfg.ServerAddr
	mc.cfg.ServerAddr = addr
	conn := mc.conn
	mc.conn = nil
	mc.pathVersion++
	if mc.dialCancel != nil {
		mc.dialCancel()
	}
	mc.mu.Unlock()
	select {
	case mc.pathChanged <- struct{}{}:
	default:
	}

	mc.logger.Info("managed client remote address changed", "old_addr", oldAddr, "new_addr", addr)
	if conn != nil {
		_ = conn.CloseWithError(0, "managed client remote address changed")
	}
	return nil
}

// OpenServiceStream opens a stream on the current connection.
// Tracks the stream for graceful shutdown.
func (mc *ManagedClient) OpenServiceStream(ctx context.Context, serviceName string) (*quic.Stream, error) {
	mc.mu.RLock()
	conn := mc.conn
	mc.mu.RUnlock()

	if conn == nil {
		return nil, net.ErrClosed
	}
	if !mc.acquireStream() {
		return nil, net.ErrClosed
	}

	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		mc.StreamDone()
		return nil, err
	}

	if err := writeContextHeader(ctx, stream, serviceName, 0); err != nil {
		stream.Close()
		mc.StreamDone()
		return nil, err
	}

	return stream, nil
}

// OpenRelayStream opens a stream with a relay header (includes hop count).
// Tracks the stream for graceful shutdown, so call StreamDone when finished.
func (mc *ManagedClient) OpenRelayStream(ctx context.Context, serviceName string, hopCount uint8) (*quic.Stream, error) {
	mc.mu.RLock()
	conn := mc.conn
	mc.mu.RUnlock()

	if conn == nil {
		return nil, net.ErrClosed
	}
	if !mc.acquireStream() {
		return nil, net.ErrClosed
	}

	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		mc.StreamDone()
		return nil, err
	}

	if err := writeContextHeader(ctx, stream, serviceName, hopCount); err != nil {
		stream.Close()
		mc.StreamDone()
		return nil, err
	}

	return stream, nil
}

// StreamDone signals that a stream has completed. Call this after closing
// a stream obtained from OpenServiceStream or OpenRelayStream.
func (mc *ManagedClient) StreamDone() {
	mc.streamMu.Lock()
	defer mc.streamMu.Unlock()
	if mc.inflight <= 0 {
		panic("tunnel: ManagedClient.StreamDone called without matching open")
	}
	mc.inflight--
	mc.signalDrainedLocked()
}

// acquireStream registers a new in-flight stream. It returns false once
// GracefulShutdown has started, so no stream is counted after draining begins.
func (mc *ManagedClient) acquireStream() bool {
	mc.streamMu.Lock()
	defer mc.streamMu.Unlock()
	if mc.draining {
		return false
	}
	mc.inflight++
	return true
}

// signalDrainedLocked closes drained when draining has no streams left.
// Caller must hold streamMu.
func (mc *ManagedClient) signalDrainedLocked() {
	if !mc.draining || mc.inflight != 0 {
		return
	}
	select {
	case <-mc.drained:
	default:
		close(mc.drained)
	}
}

// GracefulShutdown stops accepting new streams (OpenServiceStream and
// OpenRelayStream return net.ErrClosed), waits up to timeout for in-flight
// streams to complete, then closes.
func (mc *ManagedClient) GracefulShutdown(timeout time.Duration) error {
	mc.logger.Info("graceful shutdown initiated", "timeout", timeout)

	mc.streamMu.Lock()
	if mc.drained == nil {
		mc.drained = make(chan struct{})
	}
	mc.draining = true
	mc.signalDrainedLocked()
	done := mc.drained
	mc.streamMu.Unlock()

	select {
	case <-done:
		mc.logger.Info("all streams completed, closing connection")
	case <-time.After(timeout):
		mc.logger.Warn("shutdown timeout, forcing close")
	}

	return mc.Close()
}

// Close cancels dialing, authentication and reconnection and closes the active
// connection. It is idempotent and terminal: later Connect calls return net.ErrClosed.
func (mc *ManagedClient) Close() error {
	mc.mu.Lock()
	if !mc.closed {
		mc.closed = true
		close(mc.closedCh)
	}
	if mc.cancel != nil {
		mc.cancel()
	}
	conn := mc.conn
	mc.conn = nil
	mc.state = StateDisconnected
	mc.mu.Unlock()
	if mc.cfg.OnStateChange != nil {
		mc.cfg.OnStateChange(StateDisconnected)
	}

	if conn != nil {
		return conn.CloseWithError(0, "managed client closing")
	}
	return nil
}
