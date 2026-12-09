package peer

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
)

// ResidentMagic identifies classified TLS records on the reserved peer route.
// Relays forward records without terminating or inspecting inner TLS.
const ResidentMagic = "ONR1"
const maxRecord = 64 << 10

type recordConn struct {
	net.Conn
	class     atomic.Uint32
	remaining int
	mu        sync.Mutex
}

func (c *recordConn) Read(p []byte) (int, error) {
	if c.remaining == 0 {
		var h [5]byte
		if _, err := io.ReadFull(c.Conn, h[:]); err != nil {
			return 0, err
		}
		c.remaining = int(binary.BigEndian.Uint32(h[1:]))
		if h[0] > byte(P3) || c.remaining == 0 || c.remaining > maxRecord {
			return 0, errors.New("invalid resident record")
		}
	}
	n, err := c.Conn.Read(p[:min(len(p), c.remaining)])
	c.remaining -= n
	return n, err
}
func (c *recordConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	written := 0
	for len(p) > 0 {
		n := min(len(p), maxRecord)
		var h [5]byte
		h[0] = byte(c.class.Load())
		binary.BigEndian.PutUint32(h[1:], uint32(n))
		if err := writeAll(c.Conn, h[:]); err != nil {
			return written, err
		}
		if err := writeAll(c.Conn, p[:n]); err != nil {
			return written, err
		}
		written += n
		p = p[n:]
	}
	return written, nil
}
func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

// RelayResidentRecords copies validated, bounded, opaque records. The destination
// writer is selected by the record class so each relay retains P0 admission and
// P1 eligibility/credit accounting on its own constrained link.
func RelayResidentRecords(dst [4]io.Writer, src io.Reader) (int64, error) {
	var total int64
	var h [5]byte
	var b [maxRecord + 5]byte
	for {
		if _, err := io.ReadFull(src, h[:]); err != nil {
			return total, err
		}
		n := int(binary.BigEndian.Uint32(h[1:]))
		if h[0] > 3 || n == 0 || n > maxRecord {
			return total, errors.New("invalid resident relay record")
		}
		copy(b[:5], h[:])
		if _, err := io.ReadFull(src, b[5:5+n]); err != nil {
			return total, err
		}
		if err := writeAll(dst[h[0]], b[:5+n]); err != nil {
			return total, err
		}
		total += int64(n + 5)
	}
}
