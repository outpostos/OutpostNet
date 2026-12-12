package peer

import (
	"context"
	"errors"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peerconfig"
)

const MaxChunkBytes = peerconfig.MaxChunkBytes

type EgressConfig = peerconfig.EgressConfig

var ErrEgressFull = errors.New("peer egress queue full")

type EgressSample struct {
	// Services contains cumulative per-service counters for this peer/class.
	Services                                      []EgressServiceSample
	Peer                                          string
	Class                                         Class
	Bytes, Messages, Chunks, Failures, Downgraded uint64
	// Queue gauges aggregate all classes for this peer and repeat on each
	// class row. They exclude granted writes and messages still in setup.
	// Samples resets the high-water mark to the current queue depth.
	QueuedBytes, QueuedBytesHighWater uint64
	// BytesWhileP1Backlogged counts actual bytes written by chunks dispatched
	// while P1 has an eligible chunk (a live queue on a non-busy peer).
	// All classes use the same dispatch boundary, including the last P1 chunk.
	// Idle lending is excluded; share gates allow one chunk of error (ADR-0010 D8).
	BytesWhileP1Backlogged uint64
	// P1SubmittedIneligible is union time per peer, not summed across messages.
	// Samples include an ongoing episode, so stuck setup remains observable.
	P1SubmittedIneligible    time.Duration
	P1SubmittedIneligibleMax time.Duration
}

// EgressServiceSample measures sendable demand, excluding setup, remote
// responses and physical-writer blocking. Bytes use the dispatch boundary,
// including the last chunk, and count only actual writer acceptance.
type EgressServiceSample struct {
	Service            string
	EligibleBacklog    time.Duration
	BytesWhileEligible uint64
}

type egressServiceKey struct {
	egressKey
	service string
}

type serviceBacklog struct {
	sample EgressServiceSample
	since  time.Time
}

type peerTurn struct {
	node  string
	bytes int
}

type p1Wait struct {
	submitted      int
	start, sampled time.Time
}

type egressKey struct {
	node  string
	class Class
}
type writeJob struct {
	trace        *flowTrace
	grantedAt    time.Time
	service      string
	ctx          context.Context
	node         string
	class        Class
	size         int
	grant        chan struct{}
	p1Backlogged bool
	sequence     uint64
	frameOrder   *uint64
}

// Scheduler arbitrates ready chunks across per-peer/per-class queues. It
// never dials, waits for a response, or performs network IO under its lock.
// A blocked write excludes only that peer until completion/cancellation.
type Scheduler struct {
	ctx             context.Context
	cfg             EgressConfig
	mu              sync.Mutex
	wake            chan struct{}
	queues          map[egressKey][]*writeJob
	busy            map[string]*writeJob
	queued          map[string]int
	queuedHighWater map[string]int
	stats           map[egressKey]EgressSample
	services        map[egressServiceKey]*serviceBacklog
	sequence        uint64 // Monotonic enqueue order across peers, within each class.
	next            time.Time
	// P1 byte debt; P2/P3 weighted service since both were ready.
	p1, p2, p3     float64
	p2Service      string
	p2ServiceBytes int
	p2Peers        map[string]peerTurn // Per-service byte rotation across peers.
	providedP1     int                 // Pending demand retains already earned eligible-period debt.
	p1Waits        map[string]*p1Wait
	tokens         float64
	refill         time.Time
}

func NewScheduler(ctx context.Context, cfg EgressConfig) (*Scheduler, error) {
	cfg, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	cfg.P0Sources = append([]string(nil), cfg.P0Sources...)
	s := &Scheduler{ctx: ctx, cfg: cfg, wake: make(chan struct{}, 1), queues: map[egressKey][]*writeJob{}, busy: map[string]*writeJob{}, queued: map[string]int{}, queuedHighWater: map[string]int{}, stats: map[egressKey]EgressSample{}, tokens: float64(cfg.P0BurstBytes), refill: time.Now()}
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
func (s *Scheduler) beginMessage(node string, class Class, size int) func(bool) {
	if class != P1 {
		return func(bool) {}
	}
	size = min(size, MaxFrameBytes)
	s.mu.Lock()
	s.providedP1 += size
	if s.p1Waits == nil {
		s.p1Waits = map[string]*p1Wait{}
	}
	if s.p1Waits[node] == nil {
		s.p1Waits[node] = &p1Wait{}
	}
	s.p1Waits[node].submitted++
	s.updateP1Waits(time.Now(), s.eligibleP1())
	s.mu.Unlock()
	return func(sent bool) {
		s.mu.Lock()
		s.providedP1 -= size
		s.p1Waits[node].submitted--
		s.updateP1Waits(time.Now(), s.eligibleP1())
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
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	w := &egressStream{parent: parent, cancel: cancel, ReadWriteCloser: rw, scheduler: s, ctx: ctx, node: node, source: source, class: class, admitted: admitted}
	w.trace, _ = ctx.Value(flowTraceKey{}).(*flowTrace)
	if w.trace == nil {
		w.trace = newFlow(s.ctx, node, source, class, "stream", 0)
	}
	w.stop = context.AfterFunc(ctx, func() { rw.Close() })
	w.stopScheduler = context.AfterFunc(s.ctx, func() { rw.Close() })
	return w
}

// wrapFrame retains order only for a bounded codec frame, never an open-ended
// stream. Class selection, chunk size and physical peer exclusion are unchanged.
func (s *Scheduler) wrapFrame(ctx context.Context, node, source string, class Class, rw io.ReadWriteCloser, admitted bool) io.ReadWriteCloser {
	w := s.wrap(ctx, node, source, class, rw, admitted).(*egressStream)
	w.frame = true
	return w
}

type egressStream struct {
	parent context.Context
	trace  *flowTrace
	frame  bool
	order  uint64 // Accessed only under scheduler.mu.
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
		j := &writeJob{trace: w.trace, service: w.source, ctx: w.ctx, node: w.node, class: class, size: n, grant: make(chan struct{})}
		if w.frame && class == P2 {
			j.frameOrder = &w.order
		}
		if err := s.enqueue(j); err != nil {
			if w.trace != nil {
				w.trace.emitClass("rejected", n, time.Now(), class)
			}
			return written, err
		}
		if w.trace != nil {
			w.trace.emitClass("queued", n, time.Now(), class)
		}
		stop := context.AfterFunc(w.ctx, s.signal)
		select {
		case <-j.grant:
		case <-w.ctx.Done():
			stop()
			s.release(j)
			return written, w.ctx.Err()
		case <-s.ctx.Done():
			stop()
			s.release(j)
			return written, s.ctx.Err()
		}
		stop()
		// Cancellation and a queued permit can become ready together. Do not
		// write a granted chunk after cancellation released its physical peer.
		if err := w.parent.Err(); err != nil {
			s.release(j)
			return written, err
		}
		if err := w.ctx.Err(); err != nil {
			s.release(j)
			return written, err
		}
		if err := s.ctx.Err(); err != nil {
			s.release(j)
			return written, err
		}
		got, err := w.ReadWriteCloser.Write(data[:n])
		if w.trace != nil {
			w.trace.emitClass("written", got, time.Now(), class)
		}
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
		service := s.services[egressServiceKey{k, w.source}]
		service.sample.BytesWhileEligible += uint64(got)
		s.updateServiceBacklogs(time.Now())
		s.updateP1Waits(time.Now(), s.eligibleP1())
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
	if j.frameOrder != nil {
		if *j.frameOrder == 0 {
			*j.frameOrder = j.sequence
		}
		j.sequence = *j.frameOrder
	}
	s.queued[j.node] += j.size
	s.queuedHighWater[j.node] = max(s.queuedHighWater[j.node], s.queued[j.node])
	k := egressKey{j.node, j.class}
	// A newly queued class must be visible even before its first write completes.
	if _, ok := s.stats[k]; !ok {
		s.stats[k] = EgressSample{}
	}
	q := s.queues[k]
	// Bounded P2 frames retain their first ready position across chunks.
	// Insert ahead of newer exchanges on the same peer too. Streams and
	// P0/P1 controls keep their existing per-chunk arrival order.
	index := sort.Search(len(q), func(i int) bool { return q[i].sequence > j.sequence })
	q = append(q, nil)
	copy(q[index+1:], q[index:])
	q[index] = j
	s.queues[k] = q
	s.updateServiceBacklogs(time.Now())
	s.updateP1Waits(time.Now(), s.eligibleP1())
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
				s.updateServiceBacklogs(time.Now())
				s.updateP1Waits(time.Now(), s.eligibleP1())
				if s.cfg.BytesPerSecond > 0 {
					s.next = time.Now().Add(time.Duration(float64(time.Second) * float64(j.size) / float64(s.cfg.BytesPerSecond)))
				}
				if j.trace != nil {
					j.grantedAt = time.Now()
				}
				close(j.grant)
				s.mu.Unlock()
				if j.trace != nil {
					j.trace.emitClass("granted", j.size, j.grantedAt, j.class)
				}
				continue
			}
			wait = time.Hour
		}
		s.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-s.ctx.Done():
			timer.Stop()
			s.mu.Lock()
			s.updateServiceBacklogs(time.Now())
			s.mu.Unlock()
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
	eligible := s.eligibleP1()
	available[P1] = len(eligible) > 0
	s.updateP1Waits(time.Now(), eligible)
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
				// An empty ready queue can still have a provided P1 frame
				// preparing its connection. Use the same demand snapshot as
				// debt retention, under the same lock. No credit accrues here.
				if p1Pending == 0 {
					s.p1 = 0
				}
				s.p2 = 0
				s.p3 = 0
			}
			return nil
		}
		class = P1
	}
	// Within P2 rotate opaque services by a chunk-sized byte quantum. Keep
	// bounded-frame FIFO inside each service/peer: a page producer cannot monopolize
	// all peers, and new calls within that service cannot extend an old page.
	// No service gets a different class or a reserved idle allowance.
	var chosen *writeJob
	chosenIndex := 0
	service := s.p2Service
	if class == P2 {
		current, first, next := false, "", ""
		haveFirst, haveNext := false, false
		for k, q := range s.queues {
			if k.class != class || s.busy[k.node] != nil {
				continue
			}
			for _, j := range q {
				current = current || j.service == service
				if !haveFirst || j.service < first {
					first, haveFirst = j.service, true
				}
				if j.service > service && (!haveNext || j.service < next) {
					next, haveNext = j.service, true
				}
			}
		}
		if !current || s.p2ServiceBytes >= s.cfg.ChunkBytes {
			service = first
			if haveNext {
				service = next
			}
			s.p2ServiceBytes = 0
		}
	}
	peer := ""
	if class == P2 {
		turn := s.p2Peers[service]
		current, first, next := false, "", ""
		haveFirst, haveNext := false, false
		for k, q := range s.queues {
			if k.class != P2 || s.busy[k.node] != nil {
				continue
			}
			for _, j := range q {
				if j.service != service {
					continue
				}
				current = current || k.node == turn.node
				if !haveFirst || k.node < first {
					first, haveFirst = k.node, true
				}
				if k.node > turn.node && (!haveNext || k.node < next) {
					next, haveNext = k.node, true
				}
				break
			}
		}
		if !current || turn.bytes >= s.cfg.ChunkBytes {
			turn.node, turn.bytes = first, 0
			if haveNext {
				turn.node = next
			}
		}
		if s.p2Peers == nil {
			s.p2Peers = make(map[string]peerTurn)
		}
		s.p2Peers[service] = turn
		peer = turn.node
	}
	for k, q := range s.queues {
		if k.class != class || s.busy[k.node] != nil {
			continue
		}
		if class == P2 && k.node != peer {
			continue
		}
		for i, j := range q {
			if class == P2 && j.service != service {
				continue
			}
			if chosen == nil || j.sequence < chosen.sequence {
				chosen, chosenIndex = j, i
			}
			break // First matching job is this service's oldest frame/chunk.
		}
	}
	if chosen == nil {
		return nil
	}
	node := chosen.node
	k := egressKey{node, class}
	q := s.queues[k]
	j := chosen
	// Capture demand before removing the selected chunk. Account only the
	// bytes actually written, even if this grant is cancelled or short.
	j.p1Backlogged = available[P1]
	s.queues[k] = append(q[:chosenIndex], q[chosenIndex+1:]...)
	s.queued[node] -= j.size
	// The native window and credit use the identical eligibility snapshot,
	// before dequeue, under mu. Setup cannot create unpayable share debt.
	if j.p1Backlogged {
		s.p1 += float64(j.size) * float64(s.cfg.P1Percent) / 100
		if class == P1 {
			s.p1 -= float64(j.size)
			// Borrowing the idle link must not build a debt that starves
			// P1 when P2 returns. Retire earned credit at its share rate.
			if !available[P2] {
				s.p1 = max(0, s.p1)
			}
		}
	} else {
		// Preserve the signed service balance across ineligible gaps. Positive
		// debt is bounded by pending demand (LAT3); negative balance records
		// P1 service already paid for. Erasing it while a P1 writer is busy
		// lets that peer take P1 again on every return and starve its P2 flows.
		// Ineligible bytes still earn no new credit (ADR-0010 D8).
		s.p1 = min(s.p1, float64(min(p1Pending, s.cfg.QueueBytesPerPeer)))
	}
	if !available[P3] || available[P1] {
		s.p2 = 0
		s.p3 = 0
	}
	switch class {
	case P2:
		s.p2Service = j.service
		s.p2ServiceBytes += j.size
		turn := s.p2Peers[j.service]
		turn.bytes += j.size
		s.p2Peers[j.service] = turn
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

// Samples returns cumulative counters and peer queue gauges atomically. Reading
// consumes each peer's high-water window; the next window starts at current depth.
func (s *Scheduler) Samples() []EgressSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updateP1Waits(time.Now(), s.eligibleP1())
	s.updateServiceBacklogs(time.Now())
	services := make(map[egressKey][]EgressServiceSample)
	for k, v := range s.services {
		services[k.egressKey] = append(services[k.egressKey], v.sample)
	}
	out := make([]EgressSample, 0, len(s.stats))
	for k, v := range s.stats {
		v.Services = services[k]
		sort.Slice(v.Services, func(i, j int) bool { return v.Services[i].Service < v.Services[j].Service })
		v.Peer = k.node
		v.Class = k.class
		v.QueuedBytes = uint64(s.queued[k.node])
		v.QueuedBytesHighWater = uint64(s.queuedHighWater[k.node])
		out = append(out, v)
	}
	for node := range s.queuedHighWater {
		s.queuedHighWater[node] = s.queued[node]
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
	s.updateServiceBacklogs(time.Now())
	s.updateP1Waits(time.Now(), s.eligibleP1())
	s.mu.Unlock()
	s.signal()
}

// Call under mu at each queue/busy transition and when sampling. Each service
// contributes union time, independent of overlapping frames or chunk count.
// This shares the arbiter lock; no timer, IO or extra hot-path lock is needed.
func (s *Scheduler) updateServiceBacklogs(now time.Time) {
	if s.services == nil {
		s.services = make(map[egressServiceKey]*serviceBacklog)
	}
	eligible := make(map[egressServiceKey]bool)
	for k, q := range s.queues {
		for _, j := range q {
			key := egressServiceKey{k, j.service}
			if s.services[key] == nil {
				s.services[key] = &serviceBacklog{sample: EgressServiceSample{Service: j.service}}
			}
			if j.ctx.Err() == nil && s.ctx.Err() == nil && s.busy[k.node] == nil {
				eligible[key] = true
			}
		}
	}
	for k, v := range s.services {
		if !v.since.IsZero() {
			v.sample.EligibleBacklog += now.Sub(v.since)
		}
		v.since = time.Time{}
		if eligible[k] {
			v.since = now
		}
	}
}

// All callers hold mu. A queued chunk cannot send while its peer is busy.
func (s *Scheduler) eligibleP1() map[string]bool {
	eligible := map[string]bool{}
	for k, q := range s.queues {
		if k.class != P1 || s.busy[k.node] != nil {
			continue
		}
		for _, j := range q {
			if j.ctx.Err() == nil {
				eligible[k.node] = true
				break
			}
		}
	}
	return eligible
}

// Track union time for overlapping submitted P1 messages on each peer. Update
// at every eligibility transition and sample; no timer or IO runs under mu.
func (s *Scheduler) updateP1Waits(now time.Time, eligible map[string]bool) {
	// Streams can submit chunks without a provided message frame.
	pending := map[string]bool{}
	for k, q := range s.queues {
		if k.class == P1 {
			for _, j := range q {
				if j.ctx.Err() == nil {
					pending[k.node] = true
					break
				}
			}
		}
	}
	for node, j := range s.busy {
		if j.class == P1 && j.ctx.Err() == nil {
			pending[node] = true
		}
	}
	if s.p1Waits == nil {
		s.p1Waits = map[string]*p1Wait{}
	}
	for node := range pending {
		if s.p1Waits[node] == nil {
			s.p1Waits[node] = &p1Wait{}
		}
	}
	for node, w := range s.p1Waits {
		hasDemand := w.submitted > 0 || pending[node]
		k := egressKey{node, P1}
		v := s.stats[k]
		if !w.start.IsZero() {
			v.P1SubmittedIneligible += now.Sub(w.sampled)
			v.P1SubmittedIneligibleMax = max(v.P1SubmittedIneligibleMax, now.Sub(w.start))
		}
		if hasDemand && !eligible[node] && s.ctx.Err() == nil {
			if w.start.IsZero() {
				w.start = now
			}
			w.sampled = now
		} else {
			w.start = time.Time{}
			w.sampled = time.Time{}
		}
		s.stats[k] = v
		if !hasDemand {
			delete(s.p1Waits, node)
		}
	}
}
