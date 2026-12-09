package state

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type net117Sample struct {
	Wall, Lock, Encode, Write, Fsync, Index int64
	Queue                                   int64
	start                                   time.Time
}

var net117Active *net117Sample // only accessed under the receiver commit lock
var net117Queue atomic.Int64
var net117Mu sync.Mutex
var net117Rows []net117Sample

func net117Begin() *net117Sample {
	return &net117Sample{start: time.Now(), Queue: net117Queue.Add(1) - 1}
}
func (p *net117Sample) locked() { p.Lock = time.Since(p.start).Nanoseconds(); net117Active = p }
func net117Phase(phase string, d time.Duration) {
	if net117Active == nil {
		return
	}
	switch phase {
	case "encode":
		net117Active.Encode += d.Nanoseconds()
	case "write":
		net117Active.Write += d.Nanoseconds()
	case "fsync":
		net117Active.Fsync += d.Nanoseconds()
	}
}
func (p *net117Sample) end() {
	p.Wall = time.Since(p.start).Nanoseconds()
	net117Queue.Add(-1)
	net117Mu.Lock()
	net117Rows = append(net117Rows, *p)
	net117Mu.Unlock()
}
func net117Env(key string, fallback int) int {
	if s := os.Getenv(key); s != "" {
		n, e := strconv.Atoi(s)
		if e != nil {
			panic(e)
		}
		return n
	}
	return fallback
}
func net117Distribution(ns []int64) map[string]any {
	sort.Slice(ns, func(i, j int) bool { return ns[i] < ns[j] })
	var sum int64
	for _, n := range ns {
		sum += n
	}
	if len(ns) == 0 {
		return nil
	}
	q := func(p float64) float64 {
		i := int(float64(len(ns))*p+0.999999) - 1
		if i < 0 {
			i = 0
		}
		return float64(ns[i]) / 1e6
	}
	return map[string]any{"count": len(ns), "total_ms": float64(sum) / 1e6, "p50_ms": q(.5), "p95_ms": q(.95), "p99_ms": q(.99), "max_ms": q(1)}
}

// The RANGE-2 scale producer sends 100-member streams sequentially with no
// artificial delay. Three workers model simultaneous inbound peer callbacks.
// This measures the real Net HandlePush callback, not the Mesh/agent envelope.
func TestNET117Attribution(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("fsync attribution requires Linux")
	}
	out := os.Getenv("NET117_OUTPUT")
	if out == "" {
		t.Skip("manual hosted benchmark")
	}
	if err := os.MkdirAll(out, 0700); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	source, err := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewDurableStore(DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	engine, err := NewGossipEngine(GossipConfig{NodeID: "reader", Store: target, Syncer: loopSyncer{net: newLoopNet(), from: "reader"}})
	if err != nil {
		t.Fatal(err)
	}
	net117Rows = nil
	var pushes []int64
	var pushMu sync.Mutex
	jobs := make(chan []Entry, 3)
	errs := make(chan error, 3)
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for entries := range jobs {
				start := time.Now()
				_, e := engine.HandlePush(ctx, PushRequest{SourceNodeID: "writer", PolicyID: source.Policy().ID(), Entries: entries})
				pushMu.Lock()
				pushes = append(pushes, time.Since(start).Nanoseconds())
				pushMu.Unlock()
				if e != nil {
					errs <- e
					return
				}
			}
		}()
	}
	started := time.Now()
	counts := []int{net117Env("NET117_PREDECESSOR", 7500), net117Env("NET117_ENTITIES", 120500)}
	for stage, count := range counts {
		for start := 0; start < count; start += 100 {
			n := min(100, count-start)
			mutations := make([]BatchMutation, n)
			for i := range mutations {
				size := 256
				if stage == 0 {
					size = 28 * 1024
				}
				mutations[i] = BatchMutation{Key: fmt.Sprintf("entity/%d/%06d", stage, start+i), Value: bytes.Repeat([]byte{'x'}, size)}
			}
			since := source.CurrentPosition()
			if _, err := source.PutBatch(ctx, mutations); err != nil {
				t.Fatal(err)
			}
			// Read through wire JSON to remove the local full-manifest convenience
			// adapter and exercise precisely the replication Apply path.
			entries, err := source.ReplicationChangesSince(ctx, since, 0)
			if err != nil {
				t.Fatal(err)
			}
			// Only retain this batch's receipts; source positions are monotonic.
			tail := entries[len(entries)-n-1:]
			data, err := json.Marshal(tail)
			if err != nil {
				t.Fatal(err)
			}
			var wire []Entry
			if err := json.Unmarshal(data, &wire); err != nil {
				t.Fatal(err)
			}
			select {
			case jobs <- wire:
			case e := <-errs:
				t.Fatal(e)
			}
		}
	}
	close(jobs)
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	elapsed := time.Since(started)
	// No dropped/canceled samples; verify complete visible content independently.
	hash := func(s Store) string {
		entries, e := s.ListEntries(ctx)
		if e != nil {
			t.Fatal(e)
		}
		h := sha256.New()
		for _, e := range entries {
			h.Write([]byte(e.Key))
			h.Write(e.Value)
		}
		return fmt.Sprintf("%x", h.Sum(nil))
	}
	if hash(source) != hash(target) {
		t.Fatal("replica content mismatch")
	}
	samples := net117Rows
	stages := map[string][]int64{}
	maxQueue := int64(0)
	for _, p := range samples {
		for k, v := range map[string]int64{"wall": p.Wall, "lock": p.Lock, "encode": p.Encode, "write": p.Write, "fsync": p.Fsync, "index_publish": p.Index, "other": p.Wall - p.Lock - p.Encode - p.Write - p.Fsync - p.Index} {
			stages[k] = append(stages[k], v)
		}
		maxQueue = max(maxQueue, p.Queue)
	}
	summary := map[string]any{"go": runtime.Version(), "os": runtime.GOOS, "gomaxprocs": runtime.GOMAXPROCS(0), "predecessor": counts[0], "entities": counts[1], "batch": 100, "workers": 3, "elapsed_s": elapsed.Seconds(), "max_queued_apply": maxQueue, "push": net117Distribution(pushes), "content_sha256": hash(target)}
	for k, ns := range stages {
		summary[k] = net117Distribution(ns)
	}
	data, _ := json.MarshalIndent(summary, "", "  ")
	if err := os.WriteFile(filepath.Join(out, "summary.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(out, "applies.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	enc := json.NewEncoder(f)
	for _, p := range samples {
		if err := enc.Encode(p); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()
	t.Log(string(data))
}
