package peer

import (
	"math/bits"
	"sync"
)

type payloadBuffer struct{ data []byte }

// Bound retained memory and keep reuse independent of garbage collection. Active
// requests still have the existing frame/deadline bounds. Small control frames
// do not take this mutex or depend on cache availability.
var payloadBuffers struct {
	sync.Mutex
	free  [23][]*payloadBuffer
	bytes int
}

const maxCachedPayloadBytes = 8 << 20

// Only the forwarding server borrows buffers: its transport consumes input
// synchronously. Generic handlers and responses keep their owned byte slices.
func framePayload(size int, borrow bool) ([]byte, func()) {
	if !borrow || size < 64<<10 {
		return make([]byte, size), nil
	}
	// The caller enforces MaxFrameBytes before allocating. Round only the index;
	// allocate the actual payload size, with no speculative capacity.
	index := bits.Len(uint(size - 1))
	payloadBuffers.Lock()
	var buffer *payloadBuffer
	bucket := payloadBuffers.free[index]
	if len(bucket) > 0 {
		buffer = bucket[len(bucket)-1]
		bucket[len(bucket)-1] = nil
		payloadBuffers.free[index] = bucket[:len(bucket)-1]
		payloadBuffers.bytes -= cap(buffer.data)
	}
	payloadBuffers.Unlock()
	if buffer == nil {
		buffer = &payloadBuffer{}
	}
	if cap(buffer.data) < size {
		buffer.data = make([]byte, size)
	} else {
		buffer.data = buffer.data[:size]
	}
	return buffer.data, func() {
		payloadBuffers.Lock()
		defer payloadBuffers.Unlock()
		if payloadBuffers.bytes+cap(buffer.data) <= maxCachedPayloadBytes {
			payloadBuffers.free[index] = append(payloadBuffers.free[index], buffer)
			payloadBuffers.bytes += cap(buffer.data)
		}
	}
}
