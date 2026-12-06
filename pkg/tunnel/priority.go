package tunnel

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
)

const classFlag = uint16(1 << 13)

type classKey struct{}

func WithClasses(ctx context.Context, forward, reply uint8) context.Context {
	return context.WithValue(ctx, classKey{}, [2]uint8{forward, reply})
}

// WriteClassHeader carries the PeerTransport classes through opaque relay
// streams. A packed byte follows the optional hop byte. Old unclassified
// headers still parse; older agents reject this new flag explicitly.
func WriteClassHeader(w io.Writer, service string, hop, forward, reply uint8) error {
	if service == "" || len(service) > maxServiceNameLen || forward > 3 || reply > 3 {
		return fmt.Errorf("invalid classified stream header")
	}
	flags := uint16(len(service)) | classFlag
	if hop > 0 {
		flags |= relayFlag
	}
	if err := binary.Write(w, binary.BigEndian, flags); err != nil {
		return err
	}
	if _, err := io.WriteString(w, service); err != nil {
		return err
	}
	if hop > 0 {
		if _, err := w.Write([]byte{hop}); err != nil {
			return err
		}
	}
	_, err := w.Write([]byte{forward<<2 | reply})
	return err
}

func writeContextHeader(ctx context.Context, w io.Writer, service string, hop uint8) error {
	if classes, ok := ctx.Value(classKey{}).([2]uint8); ok {
		return WriteClassHeader(w, service, hop, classes[0], classes[1])
	}
	if hop > 0 {
		return WriteRelayHeader(w, service, hop)
	}
	return WriteServiceHeader(w, service)
}
