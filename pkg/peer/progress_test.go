package peer

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestExchangeTimeoutDerivation(t *testing.T) {
	cfg := EgressConfig{BytesPerSecond: 1024, ChunkBytes: 4096, P1Percent: 30}
	p1 := exchangeTimeouts(cfg, P1)
	if p1.NoProgress < 106*time.Second || p1.NoProgress > 107*time.Second || p1.Overall != 10*time.Minute {
		t.Fatalf("limits=%+v", p1)
	}
	cfg.NoProgressTimeout = 2 * time.Second
	cfg.ExchangeTimeout = time.Minute
	if got := exchangeTimeouts(cfg, P2); got != (ExchangeTimeouts{2 * time.Second, time.Minute}) {
		t.Fatal(got)
	}
	for _, cfg := range []EgressConfig{{NoProgressTimeout: -1}, {ExchangeTimeout: -1}} {
		if cfg.Validate() == nil {
			t.Fatal("accepted negative timeout")
		}
	}
}

// Default socket clients already have the default idle/cap policy. Dispatch
// must not depend on the caller reading an identical policy before its reply.
func TestDefaultProxyDispatchDoesNotWaitForPolicyRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	client, conn := net.Pipe()
	server := &Server{borrowPayload: true, conns: map[net.Conn]bool{conn: true}}
	entered, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		server.handle(ctx, conn, nil, func(context.Context, Request) ([]byte, error) {
			close(entered)
			return []byte("remote-ack"), nil
		}, nil)
	}()
	defer func() { client.Close(); <-done }()
	if err := writeFrame(client, Request{Node: "b", Service: "host", Class: P0, Progress: true}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("dispatch waited for an unnecessary default-policy frame")
	}
	var out response
	if err := readFrame(client, &out); err != nil || out.Progress || string(out.Data) != "remote-ack" {
		t.Fatalf("expected final remote reply: %+v %v", out, err)
	}
}

func TestExchangeStallsAndCallerCancellation(t *testing.T) {
	for _, stage := range []string{"dial", "write", "read", "callback", "caller", "caller-cause"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(context.Canceled)
			caller := stage == "caller" || stage == "caller-cause"
			entered, canceled := make(chan struct{}), make(chan struct{})
			wire := &Client{Timeouts: ExchangeTimeouts{NoProgress: 150 * time.Millisecond, Overall: 3 * time.Second}}
			wire.Dial = func(ctx context.Context, _ string) (net.Conn, error) {
				if stage == "dial" {
					close(entered)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				a, b := net.Pipe()
				go func() {
					defer b.Close()
					if stage == "write" {
						close(entered)
						<-ctx.Done()
						return
					}
					var req Request
					if readFrame(b, &req) != nil {
						return
					}
					close(entered)
					<-ctx.Done()
				}()
				return a, nil
			}
			if stage == "callback" || caller {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				srv := Serve(ctx, ln, nil, func(ctx context.Context, _ Request) ([]byte, error) {
					close(entered)
					<-ctx.Done()
					close(canceled)
					return nil, ctx.Err()
				}, nil)
				defer srv.Close()
				wire.Dial = func(ctx context.Context, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
				}
			}
			result := make(chan error, 1)
			go func() { _, err := wire.Message(ctx, "b", "state", P2, []byte("page")); result <- err }()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("did not reach stage")
			}
			expected := ErrNoProgress
			if caller {
				expected = context.Canceled
				if stage == "caller-cause" {
					expected = errors.New("caller stopped replication")
				}
				cancel(expected)
			}
			select {
			case err := <-result:
				if !errors.Is(err, expected) {
					t.Fatalf("got %v, want %v", err, expected)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("stalled exchange leaked")
			}
			if stage == "callback" || caller {
				select {
				case <-canceled:
				case <-time.After(time.Second):
					t.Fatal("remote callback not canceled")
				}
			}
		})
	}
}

// The protected local socket finishes writing before the paced downstream
// transfer. Only call-specific downstream bytes can keep the upstream alive.
func TestProxyForwardsByteProgressAndHonorsOverallCap(t *testing.T) {
	for _, cap := range []time.Duration{5 * time.Second, 600 * time.Millisecond} {
		t.Run(cap.String(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			dir, err := os.MkdirTemp("", "peer-progress-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			host, err := ListenUnix(ctx, filepath.Join(dir, "host.sock"), func(context.Context, Request) ([]byte, error) { return []byte("remote-store-ack"), nil }, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer host.Close()
			// Keep intervals well below the idle bound; total transfer exceeds it.
			sched, err := NewScheduler(ctx, EgressConfig{BytesPerSecond: 16 << 10, ChunkBytes: 1024, NoProgressTimeout: 400 * time.Millisecond, ExchangeTimeout: 5 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			downstream := NewSocketClient(filepath.Join(dir, "host.sock"))
			downstream.Egress = sched
			proxy, err := ListenUnixProxy(ctx, filepath.Join(dir, "proxy.sock"), downstream)
			if err != nil {
				t.Fatal(err)
			}
			defer proxy.Close()
			client := NewSocketClient(filepath.Join(dir, "proxy.sock"))
			client.Timeouts = ExchangeTimeouts{NoProgress: 400 * time.Millisecond, Overall: cap}
			start := time.Now()
			out, err := client.Message(ctx, "b", "state", P2, make([]byte, 32<<10))
			if cap == 600*time.Millisecond {
				if !errors.Is(err, ErrExchangeTimeout) {
					t.Fatalf("cap ignored: %q %v", out, err)
				}
				return
			}
			if err != nil || string(out) != "remote-store-ack" {
				t.Fatalf("progress mistaken for final acknowledgement: %q %v", out, err)
			}
			if time.Since(start) < time.Second {
				t.Fatal("fixture did not cross the idle limit")
			}
		})
	}
}

func TestReceiverProgressAndStall(t *testing.T) {
	for _, progress := range []bool{false, true} {
		t.Run(map[bool]string{false: "partial-frame-stall", true: "partial-frame-progress"}[progress], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			srv := serve(ctx, ln, nil, func(context.Context, Request) ([]byte, error) { return []byte("ack"), nil }, nil, false, EgressConfig{NoProgressTimeout: 200 * time.Millisecond, ExchangeTimeout: 2 * time.Second})
			defer srv.Close()
			c, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(2 * time.Second))
			if !progress {
				if _, err := c.Write([]byte{0}); err != nil {
					t.Fatal(err)
				}
				var b [1]byte
				if _, err := c.Read(b[:]); err == nil {
					t.Fatal("stalled partial frame accepted")
				}
				return
			}
			if err := writeFrame(&trickleWriter{Writer: c}, Request{Node: "b", Service: "state", Class: P2, Data: make([]byte, 64)}); err != nil {
				t.Fatal(err)
			}
			var reply response
			if err := readFrame(c, &reply); err != nil || string(reply.Data) != "ack" {
				t.Fatalf("receiver lost ongoing progress: %+v %v", reply, err)
			}
		})
	}
}

type trickleWriter struct{ io.Writer }

func (w *trickleWriter) Write(b []byte) (int, error) {
	n := 0
	for len(b) > 0 {
		size := min(16, len(b))
		got, err := w.Writer.Write(b[:size])
		n += got
		if err != nil {
			return n, err
		}
		b = b[got:]
		time.Sleep(30 * time.Millisecond)
	}
	return n, nil
}

func TestSocketPolicyIsLocalAndClientOverrideWins(t *testing.T) {
	for _, test := range []struct {
		name     string
		local    bool
		override time.Duration
		idle     bool
	}{
		{"local", true, 0, true}, {"explicit-client", true, 200 * time.Millisecond, true}, {"network-cannot-negotiate", false, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			client := &Client{localSocket: test.local, Timeouts: ExchangeTimeouts{NoProgress: test.override}, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
				a, b := net.Pipe()
				go func() {
					defer b.Close()
					var request Request
					if readFrame(b, &request) != nil {
						return
					}
					_ = writeFrame(b, response{Progress: true, Timeouts: &ExchangeTimeouts{60 * time.Millisecond, 400 * time.Millisecond}})
					<-ctx.Done()
				}()
				return a, nil
			}}
			start := time.Now()
			_, err := client.Message(ctx, "b", "state", P2, nil)
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrNoProgress) != test.idle {
				t.Fatalf("policy result: %v", err)
			}
			if test.override > 0 && time.Since(start) < test.override {
				t.Fatal("agent overrode explicit client idle limit")
			}
		})
	}
}

func TestStreamOutlivesExchangeLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "peer-stream-life-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "host.sock")
	host, err := ListenUnix(ctx, path, nil, func(context.Context, Request) (io.ReadWriteCloser, error) {
		a, b := net.Pipe()
		go func() { defer b.Close(); _, _ = io.Copy(b, b) }()
		return a, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	client := NewSocketClient(path)
	client.Timeouts = ExchangeTimeouts{40 * time.Millisecond, 60 * time.Millisecond}
	stream, err := client.OpenStream(ctx, "b", "echo", P2)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	time.Sleep(100 * time.Millisecond)
	if _, err := stream.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := io.ReadFull(stream, b[:]); err != nil || b[0] != 'x' {
		t.Fatalf("opening timeout leaked into stream: %q %v", b, err)
	}
}

func TestResponseBytesRefreshIdleWithoutBypassingCap(t *testing.T) {
	for _, cap := range []time.Duration{2 * time.Second, 180 * time.Millisecond} {
		t.Run(cap.String(), func(t *testing.T) {
			client := &Client{Timeouts: ExchangeTimeouts{150 * time.Millisecond, cap}, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
				a, b := net.Pipe()
				go func() {
					defer b.Close()
					var req Request
					if readFrame(b, &req) != nil {
						return
					}
					_ = writeFrame(&trickleWriter{b}, response{Data: make([]byte, 256)})
				}()
				return a, nil
			}}
			out, err := client.Message(context.Background(), "b", "state", P2, nil)
			if cap == 180*time.Millisecond {
				if !errors.Is(err, ErrExchangeTimeout) {
					t.Fatalf("reply escaped overall cap: %v", err)
				}
				return
			}
			if err != nil || len(out) != 256 {
				t.Fatalf("progressing reply aborted: %d %v", len(out), err)
			}
		})
	}
}
