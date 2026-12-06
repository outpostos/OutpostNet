package peer

import (
	"context"
	"errors"
	"io"
	"net"
)

// SimulatedSerial uses a single shared half-duplex byte link (net.Pipe), with
// framed requests/responses and fixed provisioned node identities. It has no IP
// listener, stream capability or persistence. It is a test adapter, not a driver
// for a real serial port or radio. Both directions share the link's backpressure.
type SimulatedSerial struct {
	source, destination string
	handler             MessageHandler
	turn                chan struct{}
}

func NewSimulatedSerialPair(a, b string, ha, hb MessageHandler) (*SimulatedSerial, *SimulatedSerial) {
	turn := make(chan struct{}, 1)
	turn <- struct{}{}
	return &SimulatedSerial{a, b, hb, turn}, &SimulatedSerial{b, a, ha, turn}
}
func (*SimulatedSerial) Shapes() Shapes { return Shapes{Messages: true} }
func (s *SimulatedSerial) OpenStream(context.Context, string, string, Class) (io.ReadWriteCloser, error) {
	return nil, ErrUnsupported
}
func (s *SimulatedSerial) Message(ctx context.Context, node, service string, class Class, data []byte) ([]byte, error) {
	if node != s.destination {
		return nil, errors.New("serial destination unknown")
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.turn:
	}
	defer func() { s.turn <- struct{}{} }()
	a, b := net.Pipe()
	defer a.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		defer b.Close()
		var r Request
		if readFrame(b, &r) != nil {
			return
		}
		r.Source = s.source
		result := response{}
		if s.handler == nil {
			result.Error = ErrUnsupported.Error()
		} else {
			var err error
			result.Data, err = s.handler(ctx, r)
			if err != nil {
				result.Error = err.Error()
			}
		}
		_ = writeFrame(b, result)
	}()
	client := &Client{Dial: func(context.Context, string) (net.Conn, error) { return a, nil }}
	return client.Message(ctx, node, service, class, data)
}
