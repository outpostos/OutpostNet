package peer

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

// Fresh Unix sockets and concurrent 768 KiB pages reproduce the agent's local
// ingress seam without hiding its cost behind a pre-established client socket.
func TestLocalSocketDispatchUnderPageLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "dispatch-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	arrivals := make(chan time.Duration, 100)
	server, err := ListenUnix(ctx, filepath.Join(dir, "peer.sock"), func(_ context.Context, r Request) ([]byte, error) {
		if r.Class == P0 {
			arrivals <- time.Since(time.Unix(0, int64(binary.BigEndian.Uint64(r.Data))))
		}
		return nil, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := NewSocketClient(filepath.Join(dir, "peer.sock"))
	pages := make([]byte, 768<<10)
	samples := make([]time.Duration, 0, 100)
	for range 100 {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 6 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if _, err := client.Message(ctx, "b", "host", P2, pages); err != nil {
					t.Error(err)
				}
			}()
		}
		close(start)
		stamp := make([]byte, 8)
		binary.BigEndian.PutUint64(stamp, uint64(time.Now().UnixNano()))
		if _, err := client.Message(ctx, "b", "host", P0, stamp); err != nil {
			t.Fatal(err)
		}
		samples = append(samples, <-arrivals)
		wg.Wait()
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	t.Logf("local dispatch n=%d p50=%s p99=%s max=%s", len(samples), samples[len(samples)/2], samples[98], samples[99])
	if samples[98] > 5*time.Millisecond {
		t.Errorf("local dispatch p99 %s > 5ms", samples[98])
	}
}
