package peer

import (
	"context"
	"errors"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

type ConnectionSample struct {
	Peer                         string
	Ready                        bool
	Setups, Reconnects, Failures uint64
	Setup, Recovery              time.Duration
	ReadyAt                      time.Time
}
type residentPeer struct {
	resident  *residentSession
	changed   chan struct{}
	reachable bool
	inbound   bool
	dialing   bool
	cancel    context.CancelFunc
	since     time.Time
	next      time.Time
	stats     ConnectionSample
}

// ResidentTransport owns one authenticated, multiplexed session per known,
// reachable peer. Only its membership/link reconciler dials. Calls wait for a
// ready session and open a logical stream; they never dial or retry a message.
type ResidentTransport struct {
	*Client
	ctx      context.Context
	cancel   context.CancelFunc
	identity *tlsutil.Identity
	open     StreamOpener
	known    func() map[string]bool
	observe  func(ConnectionSample)
	mu       sync.Mutex
	peers    map[string]*residentPeer
	incoming chan net.Conn
}

func NewResidentTransport(ctx context.Context, id *tlsutil.Identity, open StreamOpener, known func() map[string]bool, observe func(ConnectionSample)) (*ResidentTransport, error) {
	if id == nil || open == nil || known == nil {
		return nil, errors.New("resident transport requires identity, opener and link state")
	}
	ctx, cancel := context.WithCancel(ctx)
	t := &ResidentTransport{ctx: ctx, cancel: cancel, identity: id, open: open, known: known, observe: observe, peers: map[string]*residentPeer{}, incoming: make(chan net.Conn)}
	t.Client = &Client{Dial: t.dial, flowContext: ctx}
	go t.run()
	return t, nil
}
func (t *ResidentTransport) entry(node string) *residentPeer {
	p := t.peers[node]
	if p == nil {
		p = &residentPeer{changed: make(chan struct{}), stats: ConnectionSample{Peer: node}}
		t.peers[node] = p
	}
	return p
}
func (t *ResidentTransport) signal(p *residentPeer) {
	close(p.changed)
	p.changed = make(chan struct{})
}
func (t *ResidentTransport) dial(ctx context.Context, node string) (net.Conn, error) {
	for {
		t.mu.Lock()
		p := t.peers[node]
		if p == nil {
			t.mu.Unlock()
			return nil, errors.New("peer is not in membership or configured routes")
		}
		resident := p.resident
		changed := p.changed
		t.mu.Unlock()
		if resident != nil && !resident.session.IsClosed() {
			stream, err := resident.session.OpenStream()
			if err != nil {
				return nil, err
			}
			class, _, ok := RouteClasses(ctx)
			if !ok {
				class = P2
			}
			resident.mux.classes.Store(stream.StreamID(), class)
			return &residentStream{stream, resident.mux}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.ctx.Done():
			return nil, t.ctx.Err()
		case <-changed:
		}
	}
}
func (t *ResidentTransport) Samples() []ConnectionSample {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]ConnectionSample, 0, len(t.peers))
	for _, p := range t.peers {
		sample := p.stats
		sample.Ready = p.resident != nil && !p.resident.session.IsClosed()
		out = append(out, sample)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Peer < out[j].Peer })
	return out
}
func (t *ResidentTransport) Close() { t.cancel() }
func (t *ResidentTransport) run() {
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	defer func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		for _, p := range t.peers {
			if p.cancel != nil {
				p.cancel()
			}
			if p.resident != nil {
				p.resident.session.Close()
			}
			t.signal(p)
		}
	}()
	for {
		t.reconcile(t.known())
		select {
		case <-t.ctx.Done():
			return
		case <-tick.C:
		}
	}
}
func (t *ResidentTransport) reconcile(known map[string]bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	for node := range known {
		if node != t.identity.NodeID() {
			t.entry(node)
		}
	}
	for node, p := range t.peers {
		reachable := known[node] && node != t.identity.NodeID()
		// A relayed source is not an outer QUIC peer. A live authenticated inbound
		// session is itself reachability evidence until explicit link state says no.
		if _, explicit := known[node]; !explicit && p.inbound && p.resident != nil && !p.resident.session.IsClosed() {
			reachable = true
		}
		if !reachable {
			p.reachable = false
			p.since = time.Time{}
			if p.cancel != nil {
				p.cancel()
			}
			if p.resident != nil {
				p.resident.session.Close()
				p.resident = nil
				t.signal(p)
			}
			continue
		}
		if !p.reachable {
			p.since = now
			p.reachable = true
			p.next = time.Time{}
		}
		if p.resident != nil && p.resident.session.IsClosed() {
			p.resident = nil
			p.since = now
			t.signal(p)
		}
		// Same deterministic role as the peer directory. The other endpoint uses
		// this bidirectional session for its own requests too.
		if p.resident != nil || p.dialing || now.Before(p.next) || t.identity.NodeID() > node {
			continue
		}
		p.dialing = true
		ctx, cancel := context.WithTimeout(t.ctx, 2*time.Second)
		p.cancel = cancel
		go t.connect(ctx, node, p)
	}
}
func (t *ResidentTransport) connect(ctx context.Context, node string, p *residentPeer) {
	start := time.Now()
	rw, err := t.open(ctx, node, TunnelService(node))
	var resident *residentSession
	if err == nil {
		raw := &streamConn{ReadWriteCloser: rw}
		_ = raw.SetDeadline(time.Now().Add(2 * time.Second))
		stop := context.AfterFunc(ctx, func() { raw.Close() })
		defer stop()
		if err = writeAll(raw, []byte(ResidentMagic)); err == nil {
			resident, _, err = newResidentSession(ctx, raw, t.identity, node, false)
		}
		stop()
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			raw.Close()
		}
	}
	t.mu.Lock()
	p.dialing = false
	p.cancel()
	p.cancel = nil
	if err != nil || !p.reachable || t.ctx.Err() != nil {
		if resident != nil {
			resident.session.Close()
		}
		p.stats.Failures++
		p.next = time.Now().Add(100 * time.Millisecond)
		t.mu.Unlock()
		return
	}
	t.install(p, resident, time.Since(start))
	sample := p.stats
	t.mu.Unlock()
	if t.observe != nil {
		t.observe(sample)
	}
	go t.acceptSession(resident, node)
}
func (t *ResidentTransport) install(p *residentPeer, resident *residentSession, setup time.Duration) {
	if p.resident != nil {
		p.resident.session.Close()
	}
	p.resident = resident
	if p.stats.Setups > 0 {
		p.stats.Reconnects++
	}
	p.stats.Setups++
	p.stats.Ready = true
	p.stats.ReadyAt = time.Now()
	p.stats.Setup = setup
	if !p.since.IsZero() {
		p.stats.Recovery = time.Since(p.since)
	} else {
		p.stats.Recovery = setup
	}
	t.signal(p)
}

func (t *ResidentTransport) acceptSession(resident *residentSession, source string) {
	defer resident.session.Close()
	for {
		stream, err := resident.session.AcceptStreamWithContext(t.ctx)
		if err != nil {
			return
		}
		conn := &sourceConn{Conn: &residentStream{stream, resident.mux}, source: source}
		select {
		case t.incoming <- conn:
		case <-t.ctx.Done():
			conn.Close()
			return
		}
	}
}
