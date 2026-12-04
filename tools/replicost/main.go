// Command replicost runs one real replica; run.py orchestrates four processes.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/outpostos/OutpostNet/pkg/state"
)

var buildRevision = "development"

type transport struct {
	base     http.RoundTripper
	timeouts atomic.Int64
	pushes   atomic.Int64
}

func (t *transport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path == state.PushPath {
		t.pushes.Add(1)
	}
	resp, err := t.base.RoundTrip(r)
	if r.URL.Path == state.PushPath && (err != nil || resp.StatusCode != http.StatusOK) {
		t.timeouts.Add(1)
	}
	return resp, err
}
func must(err error) {
	if err != nil {
		panic(err)
	}
}
func main() {
	addr := flag.String("addr", "127.0.0.1:19001", "listener")
	peers := flag.String("peers", "", "comma separated peer URLs")
	id := flag.String("id", "node1", "node identity")
	profile := flag.String("profile", "", "CPU profile output")
	flag.Parse()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, err := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: *id})
	must(err)
	tr := &transport{base: &http.Transport{MaxIdleConnsPerHost: 8}}
	syncer, err := state.NewHTTPSyncer(state.HTTPSyncerConfig{NodeID: *id, AuthToken: "local-lab", Client: &http.Client{Transport: tr, Timeout: 10 * time.Second}})
	must(err)
	g, err := state.NewGossipEngine(state.GossipConfig{NodeID: *id, Store: s, Syncer: syncer, PeerProvider: state.NewStaticPeerProvider(strings.Split(*peers, ",")), Interval: 2 * time.Second, AntiEntropyInterval: 3 * time.Second})
	must(err)
	h, err := state.NewHTTPHandler(state.HTTPHandlerConfig{NodeID: *id, Engine: g, AuthToken: "local-lab"})
	must(err)
	mux := http.NewServeMux()
	mux.Handle("/state/", h)
	var count atomic.Int64
	s.Observe(func(e state.Entry) {
		if strings.HasPrefix(e.Key, "entity/") {
			count.Add(1)
		}
	})
	var started atomic.Bool
	done := make(chan struct{})
	var profileFile *os.File
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		if started.CompareAndSwap(false, true) {
			if *profile != "" {
				var err error
				profileFile, err = os.Create(*profile)
				must(err)
				must(pprof.StartCPUProfile(profileFile))
			}
			go func() { defer close(done); must(g.Run(ctx)) }()
		}
	})

	mux.HandleFunc("/publish", func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Start, Count int }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if req.Start < 0 || req.Count <= 0 || req.Count > 100 {
			http.Error(w, "invalid publication batch", 400)
			return
		}
		// Reflect only at this compatibility boundary: protocol 3.0 has no PutBatch.
		// Both revisions publish the same 100 values per call, through their real APIs.
		batch := reflect.ValueOf(s).MethodByName("PutBatch")
		if batch.IsValid() {
			mutations := reflect.MakeSlice(batch.Type().In(1), req.Count, req.Count)
			for i := 0; i < req.Count; i++ {
				m := mutations.Index(i)
				m.FieldByName("Key").SetString(fmt.Sprintf("entity/%08d", req.Start+i))
				m.FieldByName("Value").SetBytes([]byte(`{"entity":true,"payload":"` + strings.Repeat("x", 256) + `"}`))
			}
			out := batch.Call([]reflect.Value{reflect.ValueOf(r.Context()), mutations})
			if !out[1].IsNil() {
				http.Error(w, fmt.Sprint(out[1].Interface()), 500)
				return
			}
		} else {
			for i := 0; i < req.Count; i++ {
				_, e := s.Put(r.Context(), fmt.Sprintf("entity/%08d", req.Start+i), []byte(`{"entity":true,"payload":"`+strings.Repeat("x", 256)+`"}`))
				if e != nil {
					http.Error(w, e.Error(), 500)
					return
				}
			}
		}
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		var usage syscall.Rusage
		must(syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		out := map[string]any{"revision": buildRevision, "protocol": state.StateProtocolVersion.String(), "visible": count.Load(), "push_errors": tr.timeouts.Load(), "push_requests": tr.pushes.Load(), "cpu_seconds": float64(usage.Utime.Sec+usage.Stime.Sec) + float64(usage.Utime.Usec+usage.Stime.Usec)/1e6, "heap_bytes": mem.HeapAlloc}
		if r.URL.Query().Get("hash") == "1" {
			entries, e := s.ListEntries(r.Context())
			must(e)
			sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
			hash := sha256.New()
			n := 0
			for _, e := range entries {
				if strings.HasPrefix(e.Key, "entity/") {
					raw, er := json.Marshal(struct {
						Key      string
						Value    []byte
						Version  state.StateVersion
						ChangeID state.ChangeID
					}{e.Key, e.Value, e.Version, e.ChangeID})
					must(er)
					hash.Write(raw)
					n++
				}
			}
			out["content_sha256"] = hex.EncodeToString(hash.Sum(nil))
			out["content_count"] = n
		}
		must(json.NewEncoder(w).Encode(out))
	})
	mux.HandleFunc("/stop", func(w http.ResponseWriter, r *http.Request) {
		cancel()
		if started.Load() {
			<-done
		}
		if profileFile != nil {
			pprof.StopCPUProfile()
			must(profileFile.Close())
		}
	})
	must(http.ListenAndServe(*addr, mux))
}
