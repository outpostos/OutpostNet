// Command digestcost measures real Net engines without changing product code.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/outpostos/OutpostNet/pkg/state"
)

// Set with -ldflags "-X main.buildRevision=<git revision>".
var buildRevision = "development"

type traffic struct {
	Requests            int64            `json:"requests"`
	RequestBytes        int64            `json:"request_bytes"`
	ResponseBytes       int64            `json:"response_bytes"`
	DigestHashJSONBytes int64            `json:"digest_hash_json_bytes"`
	DigestJSONBytes     int64            `json:"digest_json_bytes"`
	DigestExchangeBytes int64            `json:"digest_exchange_bytes"`
	EnvelopeBytes       int64            `json:"push_envelope_bytes"`
	EntryBytes          map[string]int64 `json:"push_entry_bytes"`
	DigestPages         int64            `json:"digest_pages"`
	PushPages           int64            `json:"push_pages"`
	MaxRequestBytes     int64            `json:"max_request_bytes"`
}

// Every body byte belongs to exactly one class. Headers/TCP/TLS are excluded.
// A digest exchange includes its request envelope and empty/diff response.
func account(path string, request, response []byte) (traffic, error) {
	t := traffic{Requests: 1, RequestBytes: int64(len(request)), ResponseBytes: int64(len(response)), MaxRequestBytes: int64(len(request)), EntryBytes: map[string]int64{}}
	var req struct {
		StartKey  *string           `json:"start_key"`
		Digest    json.RawMessage   `json:"digest"`
		RangeHash json.RawMessage   `json:"range_hash"`
		Entries   []json.RawMessage `json:"entries"`
	}
	if err := json.Unmarshal(request, &req); err != nil {
		return t, err
	}
	switch {
	case path == state.PullPath && req.StartKey != nil:
		t.DigestPages = 1
		t.DigestJSONBytes = int64(len(req.Digest))
		t.DigestHashJSONBytes = int64(len(req.RangeHash))
		t.DigestExchangeBytes = t.RequestBytes + t.ResponseBytes
	case path == state.PushPath:
		t.PushPages = 1
		t.EnvelopeBytes = t.RequestBytes + t.ResponseBytes
		for _, raw := range req.Entries {
			var entry struct {
				Key string `json:"key"`
			}
			if err := json.Unmarshal(raw, &entry); err != nil {
				return t, err
			}
			kind := ""
			switch {
			case strings.HasPrefix(entry.Key, "link-metrics/"):
				kind = "link"
			case strings.HasPrefix(entry.Key, "node-lease/"):
				kind = "lease"
			case strings.HasPrefix(entry.Key, "election/term/"):
				kind = "election"
			default:
				return t, fmt.Errorf("unexpected measured push key %q", entry.Key)
			}
			t.EntryBytes[kind] += int64(len(raw))
			t.EnvelopeBytes -= int64(len(raw))
		}
	default:
		return t, fmt.Errorf("unexpected request path %s", path)
	}
	return t, nil
}
func (t *traffic) add(v traffic) {
	t.Requests += v.Requests
	t.RequestBytes += v.RequestBytes
	t.ResponseBytes += v.ResponseBytes
	t.DigestJSONBytes += v.DigestJSONBytes
	t.DigestHashJSONBytes += v.DigestHashJSONBytes
	t.DigestExchangeBytes += v.DigestExchangeBytes
	t.EnvelopeBytes += v.EnvelopeBytes
	t.DigestPages += v.DigestPages
	t.PushPages += v.PushPages
	if v.MaxRequestBytes > t.MaxRequestBytes {
		t.MaxRequestBytes = v.MaxRequestBytes
	}
	if t.EntryBytes == nil {
		t.EntryBytes = map[string]int64{}
	}
	for k, n := range v.EntryBytes {
		t.EntryBytes[k] += n
	}
}

type meter struct {
	base    http.RoundTripper
	enabled atomic.Bool
	mu      sync.Mutex
	total   traffic
}

func (m *meter) RoundTrip(r *http.Request) (*http.Response, error) {
	if !m.enabled.Load() {
		return m.base.RoundTrip(r)
	}
	request, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(request))
	resp, err := m.base.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	response, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(response))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("measurement HTTP status %d", resp.StatusCode)
	}
	v, err := account(r.URL.Path, request, response)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.total.add(v)
	m.mu.Unlock()
	return resp, nil
}
func (m *meter) reset() { m.mu.Lock(); defer m.mu.Unlock(); m.total = traffic{} }
func (m *meter) snapshot() traffic {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.total
	t.EntryBytes = map[string]int64{}
	for k, v := range m.total.EntryBytes {
		t.EntryBytes[k] = v
	}
	return t
}

type replica struct {
	store  *state.MemoryStore
	engine *state.GossipEngine
	server *httptest.Server
	id     string
}
type round struct {
	Phase       string   `json:"phase"`
	Node        string   `json:"node"`
	WallSeconds float64  `json:"wall_seconds"`
	CPUSeconds  float64  `json:"process_cpu_seconds,omitempty"`
	Traffic     *traffic `json:"traffic,omitempty"`
}
type result struct {
	Schema           int            `json:"schema"`
	GoVersion        string         `json:"go_version"`
	OS               string         `json:"os"`
	Arch             string         `json:"arch"`
	CPUs             int            `json:"cpus"`
	GOMAXPROCS       int            `json:"gomaxprocs"`
	FixtureTime      string         `json:"fixture_time,omitempty"`
	SourceRevision   string         `json:"source_revision"`
	Protocol         string         `json:"protocol"`
	ProbeDifferences int            `json:"probe_differences"`
	KeysPerReplica   int            `json:"keys_per_replica"`
	Nodes            int            `json:"nodes"`
	PullSeconds      float64        `json:"pull_seconds"`
	PushSeconds      float64        `json:"push_seconds"`
	RequestedSeconds float64        `json:"requested_seconds"`
	MeasuredSeconds  float64        `json:"measured_seconds"`
	CPUSeconds       float64        `json:"process_cpu_seconds"`
	Writes           map[string]int `json:"local_writes"`
	ProbeRounds      []round        `json:"probe_rounds"`
	PeriodicRounds   []round        `json:"periodic_rounds"`
	Traffic          traffic        `json:"traffic"`
	DigestShare      float64        `json:"digest_share"`
	Decision         string         `json:"decision"`
}

func cpu() float64 {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		panic(err)
	}
	return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
}
func must(err error) {
	if err != nil {
		panic(err)
	}
}
func main() {
	keys := flag.Int("keys", 200000, "total keys per replica (including nine control keys)")
	pull := flag.Duration("pull", 15*time.Second, "anti-entropy period")
	push := flag.Duration("push", 2*time.Second, "push period")
	duration := flag.Duration("duration", 65*time.Second, "periodic measurement duration")
	probeDifferences := flag.Int("probe-differences", 0, "control keys changed before each serial probe (0..9)")
	fixtureTime := flag.String("fixture-time", "", "optional RFC3339 fixed fixture clock for exact byte comparisons")
	flag.Parse()
	var physical state.PhysicalClock
	fixtureNow := func() time.Time { return time.Now().UTC() }
	if *fixtureTime != "" {
		fixed, err := time.Parse(time.RFC3339Nano, *fixtureTime)
		must(err)
		physical = state.PhysicalClockFunc(func() int64 { return fixed.UnixMilli() })
		fixtureNow = func() time.Time { return fixed.UTC() }
	}
	if *probeDifferences < 0 || *probeDifferences > 9 || *keys < 12 || *pull <= 0 || *push <= 0 || *duration <= 0 {
		panic("invalid measurement configuration")
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx := context.Background()
	m := &meter{base: &http.Transport{MaxIdleConns: 32, MaxIdleConnsPerHost: 8, DisableCompression: true}}
	replicas := make([]replica, 4)
	// Populate actual built-in stores, preserving each original writer and version.
	for i := range replicas {
		id := fmt.Sprintf("outpost-node%d", i+1)
		store, err := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: id, PhysicalClock: physical})
		must(err)
		replicas[i] = replica{store: store, id: id}
	}
	for k := 0; k < *keys-9; k++ {
		owner := k % 4
		entry, err := replicas[owner].store.Put(ctx, fmt.Sprintf("outpostmesh/entities/v2/published/urn:outpostos:measurement:%08d", k), []byte(`{"stable":true}`))
		must(err)
		for i := range replicas {
			if i != owner {
				_, err = replicas[i].store.Apply(ctx, entry)
				must(err)
			}
		}
	}
	writeControl := func(kind string, n int, seq int) {
		id := replicas[n].id
		key := ""
		var value any
		switch kind {
		case "link":
			key = "link-metrics/" + id
			neighbors := []string{}
			for j := range replicas {
				if j != n {
					neighbors = append(neighbors, replicas[j].id)
				}
			}
			value = map[string]any{"node_id": id, "stable_direct_degree": 3, "updated_at": fixtureNow(), "neighbors": neighbors, "neighbors_seq": 1}
		case "lease":
			key = "node-lease/" + id
			value = map[string]any{"entityId": "urn:outpostos:node-lease:" + id, "isLive": true, "noExpiry": true, "nodeLease": map[string]any{"leaseSeq": fmt.Sprint(seq), "registrarIncarnation": "measurement-incarnation-00000000000000", "timeQuality": "TIME_QUALITY_SYNCED"}}
		case "election":
			key = "election/term/" + id
			value = map[string]any{"leader_node": id, "epoch": 1, "leader_since": "2026-12-04T00:00:00Z", "updated_at": fixtureNow()}
		}
		encoded, err := json.Marshal(value)
		must(err)
		_, err = replicas[n].store.Put(ctx, key, encoded)
		must(err)
	}
	for i := range replicas {
		writeControl("link", i, 1)
		writeControl("lease", i, 1)
	}
	writeControl("election", 0, 1)
	// Seed the nine control keys on every replica, then start normal HTTP exchanges.
	for i := range replicas {
		entries, err := replicas[i].store.ListEntries(ctx)
		must(err)
		for _, entry := range entries {
			if strings.HasPrefix(entry.Key, "outpostmesh/") {
				continue
			}
			for j := range replicas {
				if i != j {
					_, err = replicas[j].store.Apply(ctx, entry)
					must(err)
				}
			}
		}
	}
	for i := range replicas {
		syncer, err := state.NewHTTPSyncer(state.HTTPSyncerConfig{NodeID: replicas[i].id, AuthToken: "measurement-only", Client: &http.Client{Transport: m, Timeout: 2 * time.Minute}})
		must(err)
		engine, err := state.NewGossipEngine(state.GossipConfig{NodeID: replicas[i].id, Store: replicas[i].store, Syncer: syncer, PeerProvider: state.NewStaticPeerProvider(nil), Interval: *push, AntiEntropyInterval: *pull})
		must(err)
		handler, err := state.NewHTTPHandler(state.HTTPHandlerConfig{NodeID: replicas[i].id, Engine: engine, AuthToken: "measurement-only"})
		must(err)
		replicas[i].engine = engine
		replicas[i].server = httptest.NewServer(handler)
		defer replicas[i].server.Close()
	}
	// Engines are reconstructed with complete membership; inbound handlers use
	// the same store. No mock syncer, precomputed digest or fake responder is used.
	for i := range replicas {
		peers := []string{}
		for j := range replicas {
			if i != j {
				peers = append(peers, replicas[j].server.URL)
			}
		}
		syncer, err := state.NewHTTPSyncer(state.HTTPSyncerConfig{NodeID: replicas[i].id, AuthToken: "measurement-only", Client: &http.Client{Transport: m, Timeout: 2 * time.Minute}})
		must(err)
		engine, err := state.NewGossipEngine(state.GossipConfig{NodeID: replicas[i].id, Store: replicas[i].store, Syncer: syncer, PeerProvider: state.NewStaticPeerProvider(peers), Interval: *push, AntiEntropyInterval: *pull})
		must(err)
		replicas[i].engine = engine
		// Warm-up push establishes cursors, excluded from measurement.
		for attempt := 0; ; attempt++ {
			if attempt > 100 {
				panic("warm-up did not catch up")
			}
			must(engine.SyncOnce(ctx))
			status, err := engine.ReplicationStatus(ctx)
			must(err)
			caught := true
			for _, peer := range status.Peers {
				caught = caught && peer.OutboundRoundCaughtUp
			}
			if caught {
				break
			}
		}
	}
	out := result{FixtureTime: *fixtureTime, ProbeDifferences: *probeDifferences, SourceRevision: buildRevision, Schema: 1, GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0), Protocol: state.StateProtocolVersion.String(), KeysPerReplica: *keys, Nodes: 4, PullSeconds: pull.Seconds(), PushSeconds: push.Seconds(), RequestedSeconds: duration.Seconds(), Writes: map[string]int{}}
	for i := range replicas {
		// Count bytes separately from CPU. CPU probes bypass the observer entirely,
		// and include requester and all responder HTTP/GC/JSON work in this process.
		for _, phase := range []string{"bytes", "cpu"} {
			for changed := 0; changed < *probeDifferences; changed++ {
				kind, n := "link", changed
				if changed >= 4 {
					kind, n = "lease", changed-4
				}
				if changed == 8 {
					kind, n = "election", 0
				}
				writeControl(kind, n, 100+i)
			}
			runtime.GC()
			m.reset()
			m.enabled.Store(phase == "bytes")
			c := cpu()
			start := time.Now()
			must(replicas[i].engine.AntiEntropyOnce(ctx))
			r := round{Phase: phase, Node: replicas[i].id, WallSeconds: time.Since(start).Seconds(), CPUSeconds: cpu() - c}
			if phase == "bytes" {
				t := m.snapshot()
				r.Traffic = &t
			}
			out.ProbeRounds = append(out.ProbeRounds, r)
		}
	}
	runtime.GC()
	m.reset()
	m.enabled.Store(true)
	start := time.Now()
	c := cpu()
	stop := time.After(*duration)
	var wg sync.WaitGroup
	var roundMu sync.Mutex
	done := make(chan struct{})
	errors := make(chan error, 16)
	run := func(period time.Duration, fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(period)
			defer ticker.Stop()
			for {
				select {
				case <-done:
					return
				case <-ticker.C:
					if err := fn(); err != nil {
						errors <- err
						return
					}
				}
			}
		}()
	}
	for i := range replicas {
		i := i
		run(*push, func() error { return replicas[i].engine.SyncOnce(ctx) })
		run(*pull, func() error {
			s := time.Now()
			err := replicas[i].engine.AntiEntropyOnce(ctx)
			r := round{Phase: "periodic", Node: replicas[i].id, WallSeconds: time.Since(s).Seconds()}
			roundMu.Lock()
			out.PeriodicRounds = append(out.PeriodicRounds, r)
			roundMu.Unlock()
			return err
		})
	}
	// Controlled background: actual Net writes/forwarding, schema-sized records;
	// this is an explicit workload, not a claim to run Let/Mesh producers.
	for _, spec := range []struct {
		kind   string
		period time.Duration
	}{{"link", 5 * time.Second}, {"lease", 10 * time.Second}, {"election", 10 * time.Second}} {
		spec := spec
		seq := 1
		run(spec.period, func() error {
			seq++
			n := 4
			if spec.kind == "election" {
				n = 1
			}
			for i := 0; i < n; i++ {
				writeControl(spec.kind, i, seq)
			}
			roundMu.Lock()
			out.Writes[spec.kind] += n
			roundMu.Unlock()
			return nil
		})
	}
	<-stop
	close(done)
	wg.Wait()
	close(errors)
	for err := range errors {
		must(err)
	}
	out.MeasuredSeconds = time.Since(start).Seconds()
	out.CPUSeconds = cpu() - c
	out.Traffic = m.snapshot()
	out.DigestShare = float64(out.Traffic.DigestExchangeBytes) / float64(out.Traffic.RequestBytes+out.Traffic.ResponseBytes)
	out.Decision = "defer Merkle"
	if out.DigestShare > 0.30 {
		out.Decision = "schedule separate Merkle implementation after batch primitive"
	}
	for _, r := range out.ProbeRounds {
		if r.Phase == "cpu" && r.WallSeconds > pull.Seconds() {
			out.Decision = "schedule separate Merkle implementation after batch primitive"
		}
	}
	for i := range replicas {
		entries, err := replicas[i].store.ListEntries(ctx)
		must(err)
		if len(entries) != *keys {
			panic(fmt.Sprintf("replica %d has %d keys, want %d", i, len(entries), *keys))
		}
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	must(encoder.Encode(out))
}
