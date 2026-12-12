package peer

import (
	"context"
	"io"
	"sync/atomic"
	"time"
)

// FlowEvent is optional transport evidence, not a persistence acknowledgement.
// Flow is process-epoch scoped at the requesting endpoint; Direction separates
// request and reply bytes. Queued/granted/written/received counts include frame
// headers and metadata; submitted counts the provided payload.
type FlowEvent struct {
	At        time.Time `json:"at"`
	Flow      uint64    `json:"flow"`
	Peer      string    `json:"peer"`
	Service   string    `json:"service"`
	Class     Class     `json:"class"`
	Direction string    `json:"direction"`
	Kind      string    `json:"kind"`
	Bytes     int       `json:"bytes"`
}

type flowObserverKey struct{}
type flowTraceKey struct{}

var nextFlow atomic.Uint64

// WithFlowObserver enables per-exchange accounting on this context. The observer
// must be safe for concurrent calls and return promptly. It is called outside
// the scheduler lock. No payloads, keys, credentials or addresses are exposed.
// Without an observer the transport creates no trace records.
func WithFlowObserver(ctx context.Context, observe func(FlowEvent)) context.Context {
	return context.WithValue(ctx, flowObserverKey{}, observe)
}

type flowTrace struct {
	event   FlowEvent
	observe func(FlowEvent)
}

func newFlow(ctx context.Context, node, service string, class Class, direction string, id uint64) *flowTrace {
	observe, _ := ctx.Value(flowObserverKey{}).(func(FlowEvent))
	if observe == nil {
		return nil
	}
	if id == 0 {
		id = nextFlow.Add(1)
	}
	return &flowTrace{FlowEvent{Flow: id, Peer: node, Service: service, Class: class, Direction: direction}, observe}
}
func (f *flowTrace) emit(kind string, n int, at time.Time) {
	if f != nil {
		f.emitClass(kind, n, at, f.event.Class)
	}
}
func (f *flowTrace) emitClass(kind string, n int, at time.Time, class Class) {
	if f == nil {
		return
	}
	e := f.event
	e.Kind = kind
	e.Bytes = n
	e.At = at
	e.Class = class
	f.observe(e)
}

// A receiver learns the exchange metadata before consuming the raw body, so
// partial and stalled frames retain their received-byte evidence. Header bytes
// are attributed when metadata becomes available, without buffering the body.
type flowReader struct {
	io.Reader
	bind    func(any) *flowTrace
	trace   *flowTrace
	pending int
}

func (r *flowReader) Read(b []byte) (int, error) {
	n, err := r.Reader.Read(b)
	if r.trace != nil {
		r.trace.emit("received", n, time.Now())
	} else {
		r.pending += n
	}
	return n, err
}
func (r *flowReader) frameMetadata(v any) {
	if r.bind == nil {
		return
	}
	r.trace = r.bind(v)
	r.trace.emit("received", r.pending, time.Now())
	r.pending = 0
}
