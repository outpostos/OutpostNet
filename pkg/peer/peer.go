// Package peer supplies node-addressed transport for platform messages and streams.
// Successful Message calls return the remote handler's bytes, never a local
// transport admission acknowledgement. There is no durable queue in this package.
package peer

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"runtime/trace"
	"strconv"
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
	Node    string `json:"node"`
	Source  string `json:"source,omitempty"`
	Service string `json:"service"`
	Class   Class  `json:"class"`
	Stream  bool   `json:"stream,omitempty"`
	Data    []byte `json:"data,omitempty"`
}
type MessageHandler func(context.Context, Request) ([]byte, error)
type StreamHandler func(context.Context, Request) (io.ReadWriteCloser, error)
type response struct {
	Data  []byte `json:"data,omitempty"`
	Error string `json:"error,omitempty"`
}

// Client opens a fresh connection per exchange. Dial must authenticate Node.
type Client struct {
	Dial   func(context.Context, string) (net.Conn, error)
	Egress *Scheduler
}

func (*Client) Shapes() Shapes { return Shapes{true, true} }
func NewSocketClient(path string) *Client {
	return &Client{Dial: func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}
}
func (c *Client) exchange(ctx context.Context, r Request) (net.Conn, []byte, error) {
	// [DEBUG-net3blat] Temporary request phases for hosted attribution.
	ctx, task := trace.NewTask(ctx, "peer.exchange.P"+strconv.Itoa(int(r.Class)))
	defer task.End()
	trace.Log(ctx, "egress", strconv.FormatBool(c.Egress != nil))
	if r.Node == "" || r.Service == "" || r.Class > P3 {
		return nil, nil, errors.New("invalid peer request")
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
	exchangeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var finishMessage func(bool)
	if c.Egress != nil {
		finishMessage = c.Egress.beginMessage(r.Class, len(r.Data)+4)
		defer func() {
			if finishMessage != nil {
				finishMessage(false)
			}
		}()
	}
	dialRegion := trace.StartRegion(ctx, "peer.dial")
	conn, err := c.Dial(exchangeCtx, r.Node)
	dialRegion.End()
	if err != nil {
		return nil, nil, err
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
	deadline := time.Now().Add(30 * time.Second)
	if d, yes := ctx.Deadline(); yes {
		deadline = d
	}
	_ = conn.SetDeadline(deadline)
	if c.Egress != nil {
		conn = &scheduledConn{Conn: conn, writer: c.Egress.wrap(exchangeCtx, r.Node, r.Service, r.Class, conn, true)}
	}
	writeRegion := trace.StartRegion(ctx, "peer.writeFrame")
	err = writeFrame(conn, r)
	writeRegion.End()
	if err != nil {
		return nil, nil, err
	}
	if finishMessage != nil {
		finishMessage(true)
		finishMessage = nil
	}
	if c.Egress != nil {
		c.Egress.MessageSent(r.Node, r.Class)
	}
	var out response
	readRegion := trace.StartRegion(ctx, "peer.readFrame")
	err = readFrame(conn, &out)
	readRegion.End()
	if err != nil {
		return nil, nil, err
	}
	if out.Error != "" {
		if out.Error == ErrUnsupported.Error() {
			return nil, nil, ErrUnsupported
		}
		return nil, nil, errors.New(out.Error)
	}
	if err := exchangeCtx.Err(); err != nil {
		return nil, nil, err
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
func writeFrame(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > MaxFrameBytes {
		return errors.New("peer frame exceeds byte limit")
	}
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(b)))
	if _, err = io.Copy(w, io.MultiReader(bytes.NewReader(n[:]), bytes.NewReader(b))); err != nil {
		return err
	}
	return nil
}

// Keep framing independent of stream EOF; a stream may carry more bytes next.
func readFrame(r io.Reader, v any) error {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return err
	}
	size := binary.BigEndian.Uint32(n[:])
	if size > MaxFrameBytes {
		return errors.New("peer frame exceeds byte limit")
	}
	b := make([]byte, int(size))
	if _, err := io.ReadFull(r, b); err != nil {
		return err
	}
	return json.Unmarshal(b, v)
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
