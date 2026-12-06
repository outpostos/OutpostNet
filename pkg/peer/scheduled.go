package peer

import (
	"context"
	"encoding/json"
	"io"
	"net"
)

type routeClassKey struct{}

// RouteClasses exposes the admitted transport class to a routed-stream opener.
// Relays carry this metadata outside end-to-end TLS without reading payloads.
func RouteClasses(ctx context.Context) (Class, Class, bool) {
	v, ok := ctx.Value(routeClassKey{}).([2]Class)
	return v[0], v[1], ok
}

type scheduledConn struct {
	net.Conn
	writer io.ReadWriteCloser
}

func (c *scheduledConn) Write(b []byte) (int, error) { return c.writer.Write(b) }
func (c *scheduledConn) Close() error                { return c.writer.Close() }

// ReplyClass promotes durable push/delivery acknowledgements to platform
// control. Pull responses retain P2, including snapshot pages. Unknown opaque
// services retain their transport class; Net never interprets business data.
func ReplyClass(r Request) Class {
	if !r.Stream {
		var message httpMessage
		if json.Unmarshal(r.Data, &message) == nil {
			switch message.Path {
			case "/state/v1/push", "/delivery/v1/batch":
				return P1
			}
		}
	}
	if r.Class == P0 {
		return P1
	}
	return r.Class
}
