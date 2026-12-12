// Package peer supplies node-addressed transport for platform messages and streams.
// Successful Message calls return the remote handler's bytes, never a local
// transport admission acknowledgement. There is no durable queue in this package.
package peer

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"runtime"
	"time"

	"github.com/outpostos/OutpostNet/pkg/peerconfig"
)

type Class = peerconfig.Class

const (
	P0 = peerconfig.P0
	P1 = peerconfig.P1
	P2 = peerconfig.P2
	P3 = peerconfig.P3
)

type Shapes struct{ Messages, Streams bool }

var ErrUnsupported = errors.New("peer transport shape unsupported")

const MaxFrameBytes = 4 << 20

// PeerTransport implementations authenticate destinations and incoming sources.
// Socket clients trust only the local agent's protected Unix socket.
type PeerTransport interface {
	Shapes() Shapes
	Message(context.Context, string, string, Class, []byte) ([]byte, error)
	OpenStream(context.Context, string, string, Class) (io.ReadWriteCloser, error)
}

type Request struct {
	Flow     uint64 `json:"flow,omitempty"`
	Progress bool   `json:"progress,omitempty"`
	Node     string `json:"node"`
	Source   string `json:"source,omitempty"`
	Service  string `json:"service"`
	Class    Class  `json:"class"`
	Stream   bool   `json:"stream,omitempty"`
	Data     []byte `json:"data,omitempty"`
}
type MessageHandler func(context.Context, Request) ([]byte, error)
type StreamHandler func(context.Context, Request) (io.ReadWriteCloser, error)
type response struct {
	Timeouts *ExchangeTimeouts `json:"timeouts,omitempty"`
	Progress bool              `json:"progress,omitempty"`
	Data     []byte            `json:"data,omitempty"`
	Error    string            `json:"error,omitempty"`
}

// Client opens a fresh connection per exchange. Dial must authenticate Node.
type Client struct {
	Dial        func(context.Context, string) (net.Conn, error)
	Egress      *Scheduler
	Timeouts    ExchangeTimeouts
	flowContext context.Context
	localSocket bool
}

func (*Client) Shapes() Shapes { return Shapes{true, true} }
func NewSocketClient(path string) *Client {
	return &Client{localSocket: true, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}
}
func (c *Client) exchange(ctx context.Context, r Request) (net.Conn, []byte, error) {
	if r.Node == "" || r.Service == "" || r.Class > P3 {
		return nil, nil, errors.New("invalid peer request")
	}
	trace := newFlow(ctx, r.Node, r.Service, r.Class, "request", 0)
	if trace == nil && c.flowContext != nil {
		trace = newFlow(c.flowContext, r.Node, r.Service, r.Class, "request", 0)
	}
	if trace == nil && c.Egress != nil {
		trace = newFlow(c.Egress.ctx, r.Node, r.Service, r.Class, "request", 0)
	}
	if trace != nil {
		r.Flow = trace.event.Flow
	}
	if c.Egress != nil {
		if r.Class == P0 {
			encoded, err := json.Marshal(r)
			if err != nil {
				return nil, nil, err
			}
			r.Class = c.Egress.Admit(r.Node, r.Service, r.Class, len(encoded)+4)
		}
	}
	ctx = context.WithValue(ctx, routeClassKey{}, [2]Class{r.Class, ReplyClass(r)})
	if trace != nil {
		trace.event.Class = r.Class
		ctx = context.WithValue(ctx, flowTraceKey{}, trace)
		trace.emit("submitted", len(r.Data), time.Now())
	}
	r.Progress = true
	watch := watchExchange(ctx, c.exchangeBudget(), r.Class)
	defer watch.close()
	exchangeCtx := watch.ctx
	var finishMessage func(bool)
	if c.Egress != nil {
		finishMessage = c.Egress.beginMessage(r.Node, r.Class, len(r.Data)+4)
		defer func() {
			if finishMessage != nil {
				finishMessage(false)
			}
		}()
	}
	conn, err := c.Dial(exchangeCtx, r.Node)
	if err != nil {
		return nil, nil, watch.err(err)
	}
	raw := conn
	stop := context.AfterFunc(exchangeCtx, func() { raw.Close() })
	ok := false
	defer func() {
		if !ok {
			stop()
			conn.Close()
		}
	}()
	conn = &progressConn{Conn: conn, watch: watch}
	if c.Egress != nil {
		conn = &scheduledConn{Conn: conn, writer: c.Egress.wrapFrame(exchangeCtx, r.Node, r.Service, r.Class, conn, true)}
	}
	if err = writeFrame(conn, r); err != nil {
		return nil, nil, watch.err(err)
	}
	if finishMessage != nil {
		finishMessage(true)
		finishMessage = nil
	}
	if c.Egress != nil {
		c.Egress.MessageSent(r.Node, r.Class)
	}
	var reader io.Reader = conn
	if trace != nil {
		reply := newFlow(WithFlowObserver(ctx, trace.observe), r.Node, r.Service, ReplyClass(r), "reply", r.Flow)
		reader = &flowReader{Reader: conn, trace: reply}
	}
	var out response
	configured := false
	for {
		out = response{}
		if err = readFrame(reader, &out); err != nil {
			return nil, nil, watch.err(err)
		}
		if !out.Progress {
			break
		}
		// Only the protected local agent may supply the node's egress policy.
		// Explicit client limits and caller deadlines remain authoritative.
		if c.localSocket && c.Egress == nil && !configured && out.Timeouts != nil {
			limits := *out.Timeouts
			if c.Timeouts.NoProgress > 0 {
				limits.NoProgress = c.Timeouts.NoProgress
			}
			if c.Timeouts.Overall > 0 {
				limits.Overall = c.Timeouts.Overall
			}
			if limits.NoProgress > 0 && limits.Overall > 0 {
				watch.configure(limits)
				configured = true
			}
		}
	}
	if err := watch.err(nil); err != nil {
		return nil, nil, err
	}
	if out.Error != "" {
		if out.Error == ErrUnsupported.Error() {
			return nil, nil, ErrUnsupported
		}
		return nil, nil, errors.New(out.Error)
	}
	if c.Egress != nil && r.Stream {
		setup := conn.(*scheduledConn)
		writer := setup.writer.(*egressStream)
		writer.stop()
		writer.stopScheduler()
		conn = &scheduledConn{Conn: raw, writer: c.Egress.Wrap(ctx, r.Node, r.Service, r.Class, raw)}
	}
	stop()
	_ = conn.SetDeadline(time.Time{})
	ok = true
	return conn, out.Data, nil
}
func (c *Client) Message(ctx context.Context, node, service string, class Class, data []byte) ([]byte, error) {
	conn, out, err := c.exchange(ctx, Request{Node: node, Service: service, Class: class, Data: data})
	if err != nil {
		return nil, err
	}
	conn.Close()
	return out, nil
}
func (c *Client) OpenStream(ctx context.Context, node, service string, class Class) (io.ReadWriteCloser, error) {
	conn, _, err := c.exchange(ctx, Request{Node: node, Service: service, Class: class, Stream: true})
	if err != nil {
		return nil, err
	}
	return watchConn(ctx, conn), nil
}

type watchedConn struct {
	net.Conn
	stop func() bool
}

func (c *watchedConn) Close() error { c.stop(); return c.Conn.Close() }
func watchConn(ctx context.Context, c net.Conn) net.Conn {
	return &watchedConn{c, context.AfterFunc(ctx, func() { c.Close() })}
}

// Frames separate bounded JSON metadata from raw payload bytes. In particular,
// large local pages must not monopolize CPUs encoding and scanning base64 while
// a freshly accepted control request waits to run. The high bit distinguishes
// this format from legacy JSON frames; readers retain legacy compatibility.
const rawFrame = uint32(1 << 31)
const maxMetadata = 16 << 10

func writeFrame(w io.Writer, v any) error {
	var data []byte
	switch x := v.(type) {
	case Request:
		data, x.Data = x.Data, nil
		v = x
	case response:
		data, x.Data = x.Data, nil
		v = x
	}
	metadata, err := json.Marshal(v)
	if err != nil {
		return err
	}
	// Retain the former base64-inclusive limit, including metadata overhead.
	if len(metadata) > maxMetadata || len(metadata)+((len(data)+2)/3)*4+10 > MaxFrameBytes {
		return errors.New("peer frame exceeds byte limit")
	}
	var header [8]byte
	binary.BigEndian.PutUint32(header[:4], rawFrame|uint32(len(metadata)))
	binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
	for _, part := range [][]byte{header[:], metadata, data} {
		for len(part) > 0 {
			// Bounded writes also bound race instrumentation's unpreemptible copies.
			n, err := w.Write(part[:min(len(part), 16<<10)])
			if err != nil {
				return err
			}
			if n == 0 {
				return io.ErrShortWrite
			}
			part = part[n:]
			if len(part) > 0 {
				runtime.Gosched()
			}
		}
	}
	return nil
}

// Keep framing independent of stream EOF; a stream may carry more bytes next.
func readFrame(r io.Reader, v any) error { _, err := readFrameBorrowed(r, v, false); return err }
func readFrameBorrowed(r io.Reader, v any, borrow bool) (func(), error) {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(n[:])
	if size&rawFrame == 0 {
		if size > MaxFrameBytes {
			return nil, errors.New("peer frame exceeds byte limit")
		}
		b := make([]byte, int(size))
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, err
		}
		err := json.Unmarshal(b, v)
		if err == nil {
			if o, ok := r.(interface{ frameMetadata(any) }); ok {
				o.frameMetadata(v)
			}
		}
		return nil, err
	}
	size &^= rawFrame
	if size > maxMetadata {
		return nil, errors.New("peer metadata exceeds byte limit")
	}
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return nil, err
	}
	payload := uint64(binary.BigEndian.Uint32(n[:]))
	if uint64(size)+((payload+2)/3)*4+10 > MaxFrameBytes {
		return nil, errors.New("peer frame exceeds byte limit")
	}
	b := make([]byte, int(size))
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, v); err != nil {
		return nil, err
	}
	if o, ok := r.(interface{ frameMetadata(any) }); ok {
		o.frameMetadata(v)
	}
	data, release := framePayload(int(payload), borrow)
	for offset := 0; offset < len(data); {
		end := min(len(data), offset+(16<<10))
		if _, err := io.ReadFull(r, data[offset:end]); err != nil {
			return release, err
		}
		offset = end
		if offset < len(data) {
			runtime.Gosched()
		}
	}
	switch x := v.(type) {
	case *Request:
		x.Data = data
	case *response:
		x.Data = data
	default:
		return release, errors.New("invalid peer frame type")
	}
	return release, nil
}

// Call forwards authenticated source metadata across a protected local socket.
// Only an agent should call this on a host's inbound socket.
func (c *Client) Call(ctx context.Context, r Request) ([]byte, error) {
	r.Stream = false
	conn, data, err := c.exchange(ctx, r)
	if err != nil {
		return nil, err
	}
	conn.Close()
	return data, nil
}
func (c *Client) Connect(ctx context.Context, r Request) (io.ReadWriteCloser, error) {
	r.Stream = true
	conn, _, err := c.exchange(ctx, r)
	if err != nil {
		return nil, err
	}
	return watchConn(ctx, conn), nil
}
