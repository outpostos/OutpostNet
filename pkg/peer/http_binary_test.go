package peer

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"
)

// Construct the versioned wire independently of the production encoder.
func binaryHTTPFixture(metadata string, data []byte) []byte {
	b := append([]byte("ONH1"), make([]byte, 8)...)
	binary.BigEndian.PutUint32(b[4:8], uint32(len(metadata)))
	binary.BigEndian.PutUint32(b[8:12], uint32(len(data)))
	b = append(b, metadata...)
	return append(b, data...)
}

type httpGroupWire struct {
	mu       sync.Mutex
	versions map[string]bool
	raw      []bool
	fail     bool
}

func (*httpGroupWire) Shapes() Shapes { return Shapes{Messages: true} }
func (*httpGroupWire) OpenStream(context.Context, string, string, Class) (io.ReadWriteCloser, error) {
	return nil, ErrUnsupported
}
func (w *httpGroupWire) Message(ctx context.Context, node, _ string, _ Class, data []byte) ([]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.raw = append(w.raw, bytes.HasPrefix(data, []byte(httpBinaryMagic)))
	if w.fail {
		return nil, errors.New("remote unavailable")
	}
	if !w.versions[node] {
		// Exact pre-NET-122 decoder/encoder; new fields must be ignorable.
		var old struct {
			Path string
			Data []byte
		}
		if err := json.Unmarshal(data, &old); err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			Status int
			Data   []byte
		}{200, []byte(`{"node_id":"` + node + `"}`)})
	}
	h := HTTPHandler(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		_, _ = rw.Write([]byte(`{"node_id":"` + node + `"}`))
	}))
	return h(ctx, Request{Source: "a", Data: data})
}

func TestHTTPBinaryWholeGroupRollingUpgrade(t *testing.T) {
	members := []string{"a", "b", "c", "d"}
	group := NewHTTPPeerGroup("a", func() []string { return members })
	// This test drives advertisements explicitly, independently of discovery.
	group.nextDiscovery = time.Now().Add(time.Hour)
	wire := &httpGroupWire{versions: map[string]bool{"b": true, "c": true}}
	client := HTTPClientClassifiedGroup(wire, "state", func(string, []byte) Class { return P2 }, group)
	call := func(node string, raw, wantError bool) {
		t.Helper()
		url, _ := PeerURL(node, "/state/v1/push")
		resp, err := client.Post(url, "application/json", bytes.NewReader([]byte(`{}`)))
		if (err != nil) != wantError {
			t.Fatalf("exchange error: %v", err)
		}
		if resp != nil {
			resp.Body.Close()
		}
		if got := wire.raw[len(wire.raw)-1]; got != raw {
			t.Fatalf("node %s binary=%v want %v", node, got, raw)
		}
	}
	call("b", false, false)
	call("c", false, false)
	call("b", false, false) // Unknown d prevents pairwise-only upgrades.
	call("d", false, false) // Old d keeps the whole group on JSON.
	call("b", false, false)
	wire.versions["d"] = true
	call("d", false, false) // Advertise through legacy-compatible JSON first.
	call("b", true, false)
	call("c", true, false)
	// Downgrade cannot replay an ambiguous exchange. Its failure invalidates
	// the advertisement and the caller's next attempt uses legacy JSON.
	wire.versions["d"] = false
	call("d", true, true)
	call("b", false, false)
	call("d", false, false)
	wire.versions["d"] = true
	call("d", false, false)
	call("b", true, false)
	members = append(members, "e")
	call("b", false, false) // New/unknown/offline membership disables binary.
	wire.fail = true
	call("e", false, true)
	wire.fail = false
	wire.versions["e"] = true
	call("e", false, false)
	call("b", true, false)
	// Host restart has no persisted advertisements.
	group.SetPeers(func() []string { return members })
	call("b", false, false)
}

func TestHTTPBinaryConcurrentAdvertisements(t *testing.T) {
	g := NewHTTPPeerGroup("a", func() []string { return []string{"b", "c", "d"} })
	var wg sync.WaitGroup
	for _, node := range []string{"b", "c", "d"} {
		wg.Add(1)
		go func(node string) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				g.observe(node, 1)
				_ = g.binary(node)
			}
		}(node)
	}
	wg.Wait()
	if !g.binary("b") {
		t.Fatal("complete advertisements not visible")
	}
	if NewHTTPPeerGroup("a", nil).binary("b") {
		t.Fatal("unknown group enabled binary")
	}
	g.observe("d", 2)
	if g.binary("b") {
		t.Fatal("unsupported version enabled binary")
	}
}

func TestHTTPBinaryDiscoversIdleMembers(t *testing.T) {
	g := NewHTTPPeerGroup("a", func() []string { return []string{"b", "c", "d"} })
	wire := &httpGroupWire{versions: map[string]bool{"b": true, "c": true, "d": true}}
	g.observe("b", 1)
	g.discover(&httpTransport{transport: wire, service: "state"})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for !g.binary("b") {
		select {
		case <-ctx.Done():
			t.Fatal("idle members never advertised", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	// Advertisement completion may precede the bounded sweep's final return.
	g.mu.Lock()
	g.nextDiscovery = time.Now().Add(time.Hour)
	g.mu.Unlock()
}

func TestHTTPBinaryRejectsMalformedFrames(t *testing.T) {
	valid := binaryHTTPFixture(`{"Path":"/state/v1/push"}`, []byte("body"))
	oversize := append([]byte(nil), valid...)
	binary.BigEndian.PutUint32(oversize[8:12], ^uint32(0))
	metadata := append([]byte(nil), valid...)
	binary.BigEndian.PutUint32(metadata[4:8], maxMetadata+1)
	for _, b := range [][]byte{[]byte("ONH1"), valid[:len(valid)-1], append(append([]byte(nil), valid...), 0), oversize, metadata,
		binaryHTTPFixture(`{"Path":"/","Data":"YQ=="}`, nil), binaryHTTPFixture(`{`, nil), []byte("ONH2")} {
		var msg httpMessage
		if _, err := decodeHTTP(b, &msg); err == nil {
			t.Fatalf("malformed frame accepted (%d bytes)", len(b))
		}
	}
	if _, err := encodeHTTP(httpMessage{Path: "/", Data: make([]byte, MaxFrameBytes)}, true); err == nil {
		t.Fatal("max frame bound changed")
	}
	for _, raw := range []bool{false, true} {
		for _, path := range []string{"/state/v1/push", "/delivery/v1/batch", "/state/v1/pull"} {
			b, err := encodeHTTP(httpMessage{Path: path, Data: []byte("payload")}, raw)
			if err != nil {
				t.Fatal(err)
			}
			want := P1
			if path == "/state/v1/pull" {
				want = P2
			}
			if got := ReplyClass(Request{Class: P2, Data: b}); got != want {
				t.Fatal("reply classification changed", raw, path, got)
			}
		}
	}
}

// Count the complete endpoint application frame, including both headers. Link
// encryption/record/QUIC overhead is separate and unchanged by this codec.
func TestHTTPBinaryWireRatios(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		size       int
	}{
		{"state-page", "/state/v1/push", 768 << 10},
		{"delivery-envelope", "/delivery/v1/batch", 64 << 10},
		{"object-block", "", 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Repeat([]byte{255}, tc.size)
			class := P2
			if tc.path == "" {
				class = P3
			}
			var sizes [2]int
			for i, raw := range []bool{false, true} {
				body := data
				if tc.path != "" {
					var err error
					body, err = encodeHTTP(httpMessage{Path: tc.path, Data: data}, raw)
					if err != nil {
						t.Fatal(err)
					}
				}
				var frame bytes.Buffer
				if err := writeFrame(&frame, Request{Node: "b", Source: "a", Service: tc.name, Class: class, Data: body}); err != nil {
					t.Fatal(err)
				}
				sizes[i] = frame.Len()
				var out Request
				if err := readFrame(&frame, &out); err != nil {
					t.Fatal(err)
				}
				if tc.path != "" {
					var msg httpMessage
					if _, err := decodeHTTP(out.Data, &msg); err != nil {
						t.Fatal(err)
					}
					out.Data = msg.Data
				}
				if !bytes.Equal(out.Data, data) {
					t.Fatal("payload changed")
				}
			}
			t.Logf("payload=%d before=%d (%.6f wire/payload) after=%d (%.6f wire/payload)", tc.size, sizes[0], float64(sizes[0])/float64(tc.size), sizes[1], float64(sizes[1])/float64(tc.size))
			if sizes[1] > tc.size+256 {
				t.Fatal("binary body expanded")
			}
			if tc.path == "" && sizes[0] != sizes[1] {
				t.Fatal("opaque object framing changed")
			}
		})
	}
}

type httpWireSink struct{ bytes.Buffer }

func (*httpWireSink) Close() error { return nil }

func TestHTTPBinaryEgressCountsWireBytes(t *testing.T) {
	for _, raw := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		scheduler, err := NewScheduler(ctx, EgressConfig{ChunkBytes: 4096})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		data, err := encodeHTTP(httpMessage{Path: "/state/v1/push", Data: make([]byte, 64<<10)}, raw)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		sink := &httpWireSink{}
		writer := scheduler.wrapFrame(ctx, "b", "state", P2, sink, true)
		if err := writeFrame(writer, Request{Node: "b", Service: "state", Class: P2, Data: data}); err != nil {
			cancel()
			t.Fatal(err)
		}
		samples := scheduler.Samples()
		if len(samples) != 1 || samples[0].Bytes != uint64(sink.Len()) || samples[0].Bytes <= 64<<10 {
			cancel()
			t.Fatal("scheduler counted payload rather than wire", raw, sink.Len(), samples)
		}
		writer.Close()
		cancel()
	}
}

func TestBinaryHTTPHandlerPreservesPayloadAndAuthentication(t *testing.T) {
	payload := bytes.Repeat([]byte{0, 255, '"', '\\'}, 192<<10)
	h := HTTPHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/state/v1/push" || r.Header.Get("X-Outpost-Node-ID") != "a" || r.Header.Get("Authorization") != "Bearer "+InternalHTTPToken {
			t.Error("authenticated HTTP metadata changed")
		}
		got, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(got, payload) {
			t.Error("binary payload changed", err)
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write(payload)
	}))
	request := binaryHTTPFixture(`{"Path":"/state/v1/push"}`, payload)
	if _, err := h(context.Background(), Request{Data: request}); err == nil {
		t.Fatal("unauthenticated source accepted")
	}
	got, err := h(context.Background(), Request{Source: "a", Data: request})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(got, []byte("ONH1")) || len(got) > len(payload)+128 || !bytes.HasSuffix(got, payload) {
		t.Fatal("binary response expanded or changed payload", len(got))
	}
}
