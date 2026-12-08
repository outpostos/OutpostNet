package agent

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"runtime"
	"runtime/metrics"
	"runtime/trace"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// These probes cover all four in-process agents. Histogram deltas describe
// runnable goroutines across the process, not the requesting goroutine alone;
// they must not automatically excuse a failed latency assertion.
type egressLatencyProbe struct {
	t     *testing.T
	nproc string
}

type egressLatencyStart struct {
	at     time.Time
	cpu    time.Duration
	counts []uint64
	load   string
}

func newEgressLatencyProbe(t *testing.T) egressLatencyProbe {
	t.Helper()
	nproc, err := exec.Command("nproc").Output()
	if err != nil {
		// Supported macOS development hosts do not ship nproc.
		nproc, err = exec.Command("sysctl", "-n", "hw.logicalcpu").Output()
	}
	if err != nil {
		t.Fatalf("read runner CPU count: %v", err)
	}
	return egressLatencyProbe{t: t, nproc: strings.TrimSpace(string(nproc))}
}

func (p egressLatencyProbe) snapshot() (time.Duration, *metrics.Float64Histogram) {
	p.t.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		p.t.Fatalf("read process CPU time: %v", err)
	}
	cpu := time.Duration(usage.Utime.Sec+usage.Stime.Sec)*time.Second +
		time.Duration(usage.Utime.Usec+usage.Stime.Usec)*time.Microsecond
	samples := []metrics.Sample{{Name: "/sched/latencies:seconds"}}
	metrics.Read(samples)
	if samples[0].Value.Kind() != metrics.KindFloat64Histogram {
		p.t.Fatal("Go scheduler latency histogram unavailable")
	}
	return cpu, samples[0].Value.Float64Histogram()
}

func (p egressLatencyProbe) load() string {
	p.t.Helper()
	if b, err := os.ReadFile("/proc/loadavg"); err == nil {
		return strings.TrimSpace(string(b))
	}
	b, err := exec.Command("sysctl", "-n", "vm.loadavg").Output()
	if err != nil {
		p.t.Fatalf("read runner load: %v", err)
	}
	return strings.TrimSpace(string(b))
}

func (p egressLatencyProbe) begin() egressLatencyStart {
	load := p.load()
	cpu, hist := p.snapshot()
	start := egressLatencyStart{at: time.Now(), cpu: cpu, counts: append([]uint64(nil), hist.Counts...), load: load}
	if trace.IsEnabled() {
		trace.Logf(context.Background(), "NET102c", "begin start_utc=%s", start.at.UTC().Format(time.RFC3339Nano))
	}
	return start
}

func (p egressLatencyProbe) end(start egressLatencyStart, elapsed time.Duration, class string, producer, sequence int, callErr error) {
	p.t.Helper()
	if trace.IsEnabled() {
		trace.Logf(context.Background(), "NET102c", "end start_utc=%s class=%s producer=%d sequence=%d wall_ns=%d", start.at.UTC().Format(time.RFC3339Nano), class, producer, sequence, elapsed.Nanoseconds())
	}
	cpu, hist := p.snapshot()
	type bucket struct {
		Lower string `json:"lower_seconds"`
		Upper string `json:"upper_seconds"`
		Count uint64 `json:"count"`
	}
	buckets := make([]bucket, 0)
	for i, count := range hist.Counts {
		if count > start.counts[i] {
			buckets = append(buckets, bucket{
				Lower: strconv.FormatFloat(hist.Buckets[i], 'g', -1, 64),
				Upper: strconv.FormatFloat(hist.Buckets[i+1], 'g', -1, 64),
				Count: count - start.counts[i],
			})
		}
	}
	result := "remote-response"
	if callErr != nil {
		result = callErr.Error()
	}
	sample := map[string]any{
		"class": class, "producer": producer, "sequence": sequence,
		"start_utc": start.at.UTC().Format(time.RFC3339Nano),
		"wall_ns":   elapsed.Nanoseconds(), "process_cpu_ns": (cpu - start.cpu).Nanoseconds(),
		"cpu_per_wall": float64(cpu-start.cpu) / float64(elapsed),
		"nproc":        p.nproc, "runtime_cpus": runtime.NumCPU(), "gomaxprocs": runtime.GOMAXPROCS(0),
		"load_before": start.load, "load_after": p.load(),
		"sched_latency_delta": buckets, "result": result,
	}
	b, err := json.Marshal(sample)
	if err != nil {
		p.t.Fatalf("encode latency evidence: %v", err)
	}
	p.t.Logf("NET-3B-LAT sample %s", b)
}
