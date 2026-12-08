package peer

import (
	"context"
	"errors"
	"io"
	"runtime/trace"
	"sort"
	"sync"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peerconfig"
)

const MaxChunkBytes = peerconfig.MaxChunkBytes

type EgressConfig = peerconfig.EgressConfig

var ErrEgressFull = errors.New("peer egress queue full")

type EgressSample struct {
	Peer                                          string
	Class                                         Class
	Bytes, Messages, Chunks, Failures, Downgraded uint64
	// BytesWhileP1Backlogged counts actual bytes written by chunks dispatched
	// with known P1 demand (queued/in-flight chunks or provided message frames).
	// All classes use the same dispatch boundary, including the last P1 chunk.
	// Idle lending is excluded; share gates allow one chunk of error (ADR-0010 D8).
	BytesWhileP1Backlogged uint64
}

type egressKey struct {
	node  string
	class Class
}
type writeJob struct {
	ctx          context.Context
	node         string
	class        Class
	size         int
	grant        chan struct{}
	p1Backlogged bool
	sequence     uint64
}

// Scheduler arbitrates ready chunks across per-peer/per-class queues. It
// never dials, waits for a response, or performs network IO under its lock.
// A blocked write excludes only that peer until completion/cancellation.
type Scheduler struct {
	ctx      context.Context
	cfg      EgressConfig
	mu       sync.Mutex
	wake     chan struct{}
	queues   map[egressKey][]*writeJob
	busy     map[string]*writeJob
	queued   map[string]int
	stats    map[egressKey]EgressSample
	sequence uint64 // Monotonic enqueue order across peers, within each class.
	next     time.Time
	// P1 byte debt; P2/P3 weighted service since both were ready.
	p1, p2, p3 float64
	providedP1 int // Provided message bytes awaiting setup or transmission.
	tokens     float64
	refill     time.Time
}

func NewScheduler(ctx context.Context, cfg EgressConfig) (*Scheduler, error) {
	cfg, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	cfg.P0Sources = append([]string(nil), cfg.P0Sources...)
	s := &Scheduler{ctx: ctx, cfg: cfg, wake: make(chan struct{}, 1), queues: map[egressKey][]*writeJob{}, busy: map[string]*writeJob{}, queued: map[string]int{}, stats: map[egressKey]EgressSample{}, tokens: float64(cfg.P0BurstBytes), refill: time.Now()}
	go s.run()
	return s, nil
}

func (s *Scheduler) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// beginMessage counts provided P1 data as demand until its frame is written.
// It grants no permit and cannot block other peers. A failed message must
// not leave credit for a future request that supplied none of these bytes.
func (s *Scheduler) beginMessage(class Class, size int) func(bool) {
	if class != P1 {
		return func(bool) {}
	}
	size = min(size, MaxFrameBytes)
	s.mu.Lock()
	s.providedP1 += size
	s.mu.Unlock()
	return func(sent bool) {
		s.mu.Lock()
		s.providedP1 -= size
		if !sent && s.providedP1 == 0 {
			s.p1 = min(0, s.p1)
		}
		s.mu.Unlock()
	}
}

// Admit applies the allowlist and a node-wide token bucket. Sources are
// provisioned host service names on the protected socket, never caller Source
// claims. Excess or unlisted P0 traffic becomes P1, as ADR-0010 requires.
func (s *Scheduler) Admit(node, source string, class Class, size int) Class {
	if class != P0 {
		return class
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.tokens = min(float64(s.cfg.P0BurstBytes), s.tokens+now.Sub(s.refill).Seconds()*float64(s.cfg.P0BytesPerSecond))
	s.refill = now
	allowed := false
	for _, name := range s.cfg.P0Sources {
		if name == source {
			allowed = true
			break
		}
	}
	if allowed && size > 0 && float64(size) <= s.tokens {
		s.tokens -= float64(size)
		return P0
	}
	k := egressKey{node, P1}
	v := s.stats[k]
	v.Downgraded++
	s.stats[k] = v
	return P1
}

// Wrap schedules stream writes; reads and remote acknowledgement bytes are
// untouched. Close and either context cancellation release blocked IO.
func (s *Scheduler) Wrap(ctx context.Context, node, source string, class Class, rw io.ReadWriteCloser) io.ReadWriteCloser {
	return s.wrap(ctx, node, source, class, rw, false)
}
func (s *Scheduler) wrap(ctx context.Context, node, source string, class Class, rw io.ReadWriteCloser, admitted bool) io.ReadWriteCloser {
	ctx, cancel := context.WithCancel(ctx)
	w := &egressStream{cancel: cancel, ReadWriteCloser: rw, scheduler: s, ctx: ctx, node: node, source: source, class: class, admitted: admitted}
	w.stop = context.AfterFunc(ctx, func() { rw.Close() })
	w.stopScheduler = context.AfterFunc(s.ctx, func() { rw.Close() })
	return w
}

type egressStream struct {
	io.ReadWriteCloser
	scheduler           *Scheduler
	ctx                 context.Context
	node, source        string
	class               Class
	admitted            bool
	stop, stopScheduler func() bool
	cancel              context.CancelFunc
}

func (w *egressStream) Close() error {
	w.stop()
	w.stopScheduler()
	w.cancel()
	return w.ReadWriteCloser.Close()
}
func (w *egressStream) Write(data []byte) (int, error) {
	s := w.scheduler
	if w.class > P3 {
		return 0, errors.New("invalid egress class")
	}
	written := 0
	for len(data) > 0 {
		n := min(len(data), s.cfg.ChunkBytes)
		class := w.class
		if !w.admitted {
			class = s.Admit(w.node, w.source, class, n)
		}
		// [DEBUG-net3blat] Separate permit waiting from physical IO.
		grantRegion := trace.StartRegion(w.ctx, "peer.egress.grant")
		j := &writeJob{ctx: w.ctx, node: w.node, class: class, size: n, grant: make(chan struct{})}
		if err := s.enqueue(j); err != nil {
			grantRegion.End()
			return written, err
		}
		stop := context.AfterFunc(w.ctx, s.signal)
		select {
		case <-j.grant:
		case <-w.ctx.Done():
			grantRegion.End()
			stop()
			s.release(j)
			return written, w.ctx.Err()
		case <-s.ctx.Done():
			grantRegion.End()
			stop()
			s.release(j)
			return written, s.ctx.Err()
		}
		stop()
		grantRegion.End()
		writeRegion := trace.StartRegion(w.ctx, "peer.egress.write")
		got, err := w.ReadWriteCloser.Write(data[:n])
		writeRegion.End()
		if got < n && err == nil {
			err = io.ErrShortWrite
		}
		s.mu.Lock()
		delete(s.busy, w.node)
		k := egressKey{w.node, class}
		v := s.stats[k]
		v.Bytes += uint64(got)
		if j.p1Backlogged {
			v.BytesWhileP1Backlogged += uint64(got)
		}
		v.Chunks++
		if err != nil {
			v.Failures++
		}
		s.stats[k] = v
		s.mu.Unlock()
		s.signal()
		written += got
		if err != nil {
			return written, err
		}
		data = data[got:]
	}
	return written, nil
}
func (s *Scheduler) enqueue(j *writeJob) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := j.ctx.Err(); err != nil {
		return err
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.queued[j.node]+j.size > s.cfg.QueueBytesPerPeer {
		return ErrEgressFull
	}
	s.sequence++
	j.sequence = s.sequence
	s.queued[j.node] += j.size
	k := egressKey{j.node, j.class}
	s.queues[k] = append(s.queues[k], j)
	s.signal()
	return nil
}
func (s *Scheduler) run() {
	for {
		s.mu.Lock()
		wait := time.Until(s.next)
		if wait <= 0 {
			if j := s.pick(); j != nil {
				s.busy[j.node] = j
				if s.cfg.BytesPerSecond > 0 {
					s.next = time.Now().Add(time.Duration(float64(time.Second) * float64(j.size) / float64(s.cfg.BytesPerSecond)))
				}
				close(j.grant)
				s.mu.Unlock()
				continue
			}
			wait = time.Hour
		}
		s.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-s.ctx.Done():
			timer.Stop()
			return
		case <-s.wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (s *Scheduler) pick() *writeJob {
	var available [4]bool
	p1Pending := min(s.providedP1, s.cfg.QueueBytesPerPeer)
	for _, j := range s.busy {
		if j.class == P1 && j.ctx.Err() == nil {
			p1Pending += j.size
		}
	}
	for k, q := range s.queues {
		live := q[:0]
		for _, j := range q {
			if j.ctx.Err() == nil {
				live = append(live, j)
			} else {
				s.queued[k.node] -= j.size
			}
		}
		if len(live) == 0 {
			delete(s.queues, k)
		} else {
			s.queues[k] = live
			if k.class == P1 {
				for _, j := range live {
					p1Pending += j.size
				}
			}
			if s.busy[k.node] == nil {
				available[k.class] = true
			}
		}
	}
	class := P3
	switch {
	case available[P0]:
		class = P0
	case available[P1] && (s.p1 >= 0 || !available[P2]):
		class = P1
	case available[P2] && (available[P1] || !available[P3] || s.p2/float64(s.cfg.P2Weight) <= s.p3/float64(s.cfg.P3Weight)):
		class = P2
	case available[P3] && !available[P1]:
		class = P3
	default:
		if !available[P1] && !available[P2] && !available[P3] {
			if len(s.queues) == 0 && len(s.busy) == 0 {
				s.p1 = 0
				s.p2 = 0
				s.p3 = 0
			}
			return nil
		}
		class = P1
	}
	// Serve ready chunks in arrival order within the chosen class. A peer
	// with several concurrent exchanges needs service for each exchange; a
	// fixed share per peer can leave every page partially sent until timeout.
	// Physical writes still exclude only their own peer.
	var chosen *writeJob
	for k, q := range s.queues {
		if k.class != class || len(q) == 0 || s.busy[k.node] != nil {
			continue
		}
		if chosen == nil || q[0].sequence < chosen.sequence {
			chosen = q[0]
		}
	}
	if chosen == nil {
		return nil
	}
	node := chosen.node
	k := egressKey{node, class}
	q := s.queues[k]
	j := q[0]
	// Capture demand before removing the selected chunk. Account only the
	// bytes actually written, even if this grant is cancelled or short.
	j.p1Backlogged = p1Pending > 0
	s.queues[k] = q[1:]
	s.queued[node] -= j.size
	// Every class contributes to D8's denominator while P1 has demand,
	// including P3 using a connection-setup gap with no ready P2 chunk.
	if p1Pending > 0 {
		s.p1 += float64(j.size) * float64(s.cfg.P1Percent) / 100
		if class == P1 {
			s.p1 -= float64(j.size)
			// Borrowing the idle link must not build a debt that starves
			// P1 when P2 returns. Retire earned credit at its share rate.
			if !available[P2] {
				s.p1 = max(0, s.p1)
			}
		}
		// A physical write may briefly make every P1 chunk ineligible.
		// Keep its share through that gap, bounded by provided messages
		// and chunks, within the existing queue budget. Idle classes do
		// not earn credit for future messages.
		if !available[P1] {
			s.p1 = min(s.p1, float64(min(p1Pending, s.cfg.QueueBytesPerPeer)))
		}
	} else {
		// No new credit without demand. Already earned credit survives
		// gaps between ready chunks, without borrowing from future P1.
		s.p1 = max(0, s.p1)
	}
	if !available[P3] || available[P1] {
		s.p2 = 0
		s.p3 = 0
	}
	switch class {
	case P2:
		s.p2 += float64(j.size)
	case P3:
		s.p3 += float64(j.size)
	}
	return j
}

func (s *Scheduler) MessageSent(node string, class Class) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := egressKey{node, class}
	v := s.stats[k]
	v.Messages++
	s.stats[k] = v
}
func (s *Scheduler) Samples() []EgressSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]EgressSample, 0, len(s.stats))
	for k, v := range s.stats {
		v.Peer = k.node
		v.Class = k.class
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Peer == out[j].Peer {
			return out[i].Class < out[j].Class
		}
		return out[i].Peer < out[j].Peer
	})
	return out
}

func (s *Scheduler) release(j *writeJob) {
	s.mu.Lock()
	if s.busy[j.node] == j {
		delete(s.busy, j.node)
	}
	s.mu.Unlock()
	s.signal()
}
