package peer

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrNoProgress      = fmt.Errorf("peer exchange made no byte progress: %w", context.DeadlineExceeded)
	ErrExchangeTimeout = fmt.Errorf("peer exchange overall cap exceeded: %w", context.DeadlineExceeded)
)

// ExchangeTimeouts bounds an exchange, including dialing and the remote callback.
// Zero values derive the idle limit from the egress budget and use a 10 minute cap.
// Explicit caller deadlines always apply as well.
type ExchangeTimeouts struct{ NoProgress, Overall time.Duration }

func exchangeTimeouts(cfg EgressConfig, class Class) ExchangeTimeouts {
	cfg, _ = cfg.Normalize() // Agent configuration and Scheduler validate at construction.
	idle := 30 * time.Second
	if cfg.BytesPerSecond > 0 {
		rate := float64(cfg.BytesPerSecond)
		switch class {
		case P1:
			rate *= float64(cfg.P1Percent) / 100
		case P2, P3:
			rate = rate*float64(100-cfg.P1Percent)/100 - float64(cfg.P0BytesPerSecond)
			if class == P2 {
				rate *= float64(cfg.P2Weight) / float64(cfg.P2Weight+cfg.P3Weight)
			} else {
				rate *= float64(cfg.P3Weight) / float64(cfg.P2Weight+cfg.P3Weight)
			}
		}
		if rate > 0 {
			idle = max(idle, time.Duration(8*float64(cfg.ChunkBytes)/rate*float64(time.Second)))
		}
	}
	if cfg.NoProgressTimeout > 0 {
		idle = cfg.NoProgressTimeout
	}
	cap := cfg.ExchangeTimeout
	if cap == 0 {
		cap = 10 * time.Minute
	}
	return ExchangeTimeouts{idle, cap}
}
func (c *Client) exchangeBudget() EgressConfig {
	cfg := EgressConfig{}
	if c.Egress != nil {
		cfg = c.Egress.cfg
	}
	if c.Timeouts.NoProgress > 0 {
		cfg.NoProgressTimeout = c.Timeouts.NoProgress
	}
	if c.Timeouts.Overall > 0 {
		cfg.ExchangeTimeout = c.Timeouts.Overall
	}
	return cfg
}

type progressKey struct{}
type progressFunc func(int)

type exchangeWatch struct {
	parent   context.Context
	ctx      context.Context
	cancel   context.CancelCauseFunc
	capTimer *time.Timer
	timer    *time.Timer
	mu       sync.Mutex
	// Monotonic elapsed nanoseconds; -1 freezes progress after idle expiry
	// or shutdown. CAS orders byte progress against an expiring idle watch.
	last    atomic.Int64
	started time.Time
	idle    time.Duration
	overall time.Duration
	stopped bool
	report  progressFunc
}

func watchExchange(parent context.Context, cfg EgressConfig, class Class) *exchangeWatch {
	limits := exchangeTimeouts(cfg, class)
	ctx, cancel := context.WithCancelCause(parent)
	w := &exchangeWatch{parent: parent, ctx: ctx, cancel: cancel, started: time.Now(), idle: limits.NoProgress}
	w.overall = limits.Overall
	w.report, _ = parent.Value(progressKey{}).(progressFunc)
	w.timer = time.AfterFunc(w.idle, w.expire)
	w.capTimer = time.AfterFunc(limits.Overall, w.expireCap)
	return w
}
func (w *exchangeWatch) expireCap() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return
	}
	if remaining := w.overall - time.Since(w.started); remaining > 0 {
		w.capTimer.Reset(remaining)
		return
	}
	w.cancel(ErrExchangeTimeout)
}
func (w *exchangeWatch) configure(limits ExchangeTimeouts) {
	w.mu.Lock()
	defer w.mu.Unlock()
	last := w.last.Load()
	if w.stopped || last < 0 {
		return
	}
	w.idle, w.overall = limits.NoProgress, limits.Overall
	w.timer.Reset(max(0, w.idle-(time.Since(w.started)-time.Duration(last))))
	w.capTimer.Reset(max(0, w.overall-time.Since(w.started)))
}
func (w *exchangeWatch) expire() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return
	}
	for {
		last := w.last.Load()
		if last < 0 {
			return
		}
		if remaining := w.idle - (time.Since(w.started) - time.Duration(last)); remaining > 0 {
			w.timer.Reset(remaining)
			return
		}
		if w.last.CompareAndSwap(last, -1) {
			w.cancel(ErrNoProgress)
			return
		}
		// A byte arrived before expiry won the CAS. Recheck its timestamp.
	}
}
func (w *exchangeWatch) progress(n int) {
	if n <= 0 {
		return
	}
	at := time.Since(w.started).Nanoseconds()
	for last := w.last.Load(); last >= 0 && last < at; last = w.last.Load() {
		if w.last.CompareAndSwap(last, at) {
			break
		}
	}
	if w.report != nil {
		w.report(n)
	}
}
func (w *exchangeWatch) stopIdle() {
	w.mu.Lock()
	w.stopped = true
	w.last.Store(-1)
	w.timer.Stop()
	w.capTimer.Stop()
	w.mu.Unlock()
}
func (w *exchangeWatch) close() { w.stopIdle(); w.cancel(context.Canceled) }
func (w *exchangeWatch) err(err error) error {
	// Cancellation may close the remote server before it reaches this child
	// context. Preserve the caller's cause even if that close first returns EOF.
	if w.parent.Err() != nil {
		return context.Cause(w.parent)
	}
	if w.ctx.Err() != nil {
		return context.Cause(w.ctx)
	}
	return err
}

type progressConn struct {
	net.Conn
	watch *exchangeWatch
}

func (c *progressConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.watch.progress(n)
	return n, err
}
func (c *progressConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.watch.progress(n)
	return n, err
}

// Only new clients request progress frames. An old caller still receives just
// its final response. Coalescing bounds notification traffic to one frame/s;
// there is no notification when downstream bytes have stopped.
func forwardProgress(ctx context.Context, enabled bool, watch *exchangeWatch, send func(response) error) (context.Context, func()) {
	if !enabled {
		return ctx, func() {}
	}
	var mu sync.Mutex
	pending := false
	done, joined := make(chan struct{}), make(chan struct{})
	var start, stop sync.Once
	run := func() {
		defer close(joined)
		tick := time.NewTicker(max(time.Millisecond, min(time.Second, watch.idle/4)))
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-tick.C:
				mu.Lock()
				changed := pending
				pending = false
				mu.Unlock()
				if changed {
					if err := send(response{Progress: true}); err != nil {
						return
					}
				}
			}
		}
	}
	ctx = context.WithValue(ctx, progressKey{}, progressFunc(func(n int) {
		watch.progress(n)
		mu.Lock()
		pending = true
		mu.Unlock()
		// A forwarder has nothing to send until its downstream transport
		// reports bytes. Avoid a goroutine/ticker on the local dispatch path;
		// the exchange watch still bounds silent callbacks independently.
		start.Do(func() { go run() })
	}))
	return ctx, func() {
		stop.Do(func() {
			close(done)
			// If no bytes arrived, join locally and prevent a late reporter
			// from starting a worker after the final response.
			start.Do(func() { close(joined) })
			<-joined
		})
	}
}
