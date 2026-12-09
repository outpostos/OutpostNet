package state

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Queue behind the mutation lock, then wait for admission rather than relying
// on goroutine scheduling or a collection-window sleep.
func enqueueApplyGroup(t *testing.T, s *DurableStore, entries []Entry) <-chan error {
	t.Helper()
	s.commitMu.Lock()
	results := make(chan error, len(entries))
	for _, e := range entries {
		go func(e Entry) {
			ok, err := s.Apply(context.Background(), e)
			if err == nil && !ok {
				err = fmt.Errorf("not applied: %s", e.Key)
			}
			results <- err
		}(e)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.applyMu.Lock()
		n := len(s.applyQueue)
		s.applyMu.Unlock()
		if n == len(entries) {
			break
		}
		if time.Now().After(deadline) {
			s.commitMu.Unlock()
			t.Fatal("applies did not enqueue")
		}
		runtime.Gosched()
	}
	s.commitMu.Unlock()
	return results
}
func groupEntries(t *testing.T, n int) []Entry {
	t.Helper()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	entries := make([]Entry, n)
	for i := range entries {
		var err error
		entries[i], err = source.Put(context.Background(), fmt.Sprint(i), []byte("value"))
		if err != nil {
			t.Fatal(err)
		}
	}
	return entries
}
func TestDurableConcurrentApplySharesSync(t *testing.T) {
	const n = 130
	fault := &logFault{}
	cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader", wrapLog: fault.wrap}
	target := mustDurableStore(t, cfg)
	stopReader, readerDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stopReader:
				return
			default:
			}
			_, _, _ = target.Get(context.Background(), "0")
			_, _ = target.ListEntries(context.Background())
		}
	}()
	results := enqueueApplyGroup(t, target, groupEntries(t, n))
	for range n {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	close(stopReader)
	<-readerDone
	fault.mu.Lock()
	syncs := fault.syncs
	fault.mu.Unlock()
	if want := (n + durableApplyGroupLimit - 1) / durableApplyGroupLimit; syncs != want {
		t.Fatalf("%d concurrent applies issued %d fsyncs; want %d", n, syncs, want)
	}
	target.Close()
	cfg.wrapLog = nil
	target = mustDurableStore(t, cfg)
	defer target.Close()
	if got, _ := target.ListEntries(context.Background()); len(got) != n {
		t.Fatalf("recovered %d entries, want %d", len(got), n)
	}
}

type heldGroupLog struct {
	durableLog
	entered, release chan struct{}
	once             sync.Once
}

func (l *heldGroupLog) Sync() error {
	l.once.Do(func() { close(l.entered); <-l.release })
	return l.durableLog.Sync()
}
func TestDurableApplyGroupWaitsForSync(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	target := mustDurableStore(t, DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader", wrapLog: func(l durableLog) durableLog { return &heldGroupLog{durableLog: l, entered: entered, release: release} }})
	defer target.Close()
	notices := make(chan Change, 4)
	target.ObserveChanges(func(c Change) { notices <- c })
	results := enqueueApplyGroup(t, target, groupEntries(t, 4))
	<-entered
	select {
	case <-results:
		t.Fatal("Apply returned before durability")
	default:
	}
	select {
	case <-notices:
		t.Fatal("observer ran before durability")
	default:
	}
	reads := make(chan []Entry, 1)
	go func() { got, _ := target.ChangesSince(context.Background(), 0, 0); reads <- got }()
	select {
	case <-reads:
		t.Fatal("consumer read passed the reserved but unconfirmed receipt cursor")
	default:
	}
	close(release)
	if got := <-reads; len(got) != 4 {
		t.Fatal("consumer skipped the confirmed group")
	}

	for range 4 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := target.ListEntries(context.Background()); len(got) != 4 {
		t.Fatal("confirmed group missing")
	}
}
func TestDurableApplyGroupFailures(t *testing.T) {
	for _, kind := range []string{"write", "short", "sync", "rollback"} {
		t.Run(kind, func(t *testing.T) {
			fault := &logFault{}
			cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader", wrapLog: fault.wrap}
			target := mustDurableStore(t, cfg)
			fault.arm(func(f *logFault) {
				switch kind {
				case "write":
					f.failWrites = 1
				case "short":
					f.shortWrites = 1
				case "sync":
					f.failSyncs = 1
				case "rollback":
					f.shortWrites = 1
					f.failTruncate = true
				}
			})
			notices := 0
			target.ObserveChanges(func(Change) { notices++ })
			results := enqueueApplyGroup(t, target, groupEntries(t, 8))
			for range 8 {
				if err := <-results; err == nil {
					t.Fatal("failed group acknowledged")
				}
			}
			if got, _ := target.ListEntries(context.Background()); len(got) != 0 || notices != 0 {
				t.Fatal("failed group published")
			}
			if kind == "rollback" {
				if _, err := target.Put(context.Background(), "later", nil); !errors.Is(err, ErrDurableStoreUnwritable) {
					t.Fatalf("not fail closed: %v", err)
				}
			}
			target.Close()
			cfg.wrapLog = nil
			target = mustDurableStore(t, cfg)
			defer target.Close()
			if got, _ := target.ListEntries(context.Background()); len(got) != 0 {
				t.Fatal("rolled back/torn group recovered")
			}
		})
	}
}
func TestDurableApplyGroupKeepsIndividualErrors(t *testing.T) {
	target := mustDurableStore(t, DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader"})
	defer target.Close()
	entries := groupEntries(t, 3)
	entries[1].Key = ""
	entries[2].Version.HLC.WallMS = time.Now().Add(time.Hour).UnixMilli()
	target.commitMu.Lock()
	var wg sync.WaitGroup
	results := make([]error, 3)
	for i, e := range entries {
		wg.Add(1)
		go func(i int, e Entry) { defer wg.Done(); _, results[i] = target.Apply(context.Background(), e) }(i, e)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		target.applyMu.Lock()
		n := len(target.applyQueue)
		target.applyMu.Unlock()
		if n == 3 {
			break
		}
		if time.Now().After(deadline) {
			target.commitMu.Unlock()
			t.Fatal("queue not ready")
		}
		runtime.Gosched()
	}
	target.commitMu.Unlock()
	wg.Wait()
	if results[0] != nil || results[1] == nil || results[2] == nil {
		t.Fatalf("per-entry results: %v", results)
	}
	if got, _ := target.ListEntries(context.Background()); len(got) != 1 {
		t.Fatal("healthy entry blocked by refused siblings")
	}
}

type killedGroupLog struct {
	durableLog
	armed *bool
	mode  string
}

func (l *killedGroupLog) Write(data []byte) (int, error) {
	if *l.armed && l.mode == "torn" {
		n, err := l.durableLog.Write(data[:len(data)/2])
		if err != nil {
			return n, err
		}
		fmt.Println("NET117_BEFORE_SYNC")
		select {}
	}
	return l.durableLog.Write(data)
}
func (l *killedGroupLog) Sync() error {
	if *l.armed && l.mode == "complete" {
		fmt.Println("NET117_BEFORE_SYNC")
		select {}
	}
	return l.durableLog.Sync()
}
func TestDurableApplyGroupCrashChild(t *testing.T) {
	mode := os.Getenv("NET117_CRASH_MODE")
	if mode == "" {
		return
	}
	armed := false
	target := mustDurableStore(t, DurableStoreConfig{Dir: os.Getenv("NET117_CRASH_DIR"), NodeID: "reader", wrapLog: func(l durableLog) durableLog { return &killedGroupLog{durableLog: l, armed: &armed, mode: mode} }})
	if _, err := target.Put(context.Background(), "confirmed", []byte("seed")); err != nil {
		t.Fatal(err)
	}
	armed = true
	results := enqueueApplyGroup(t, target, groupEntries(t, 4))
	for range 4 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("crash hook not reached")
}
func TestDurableApplyGroupKilledBeforeSync(t *testing.T) {
	for _, mode := range []string{"torn", "complete"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDurableApplyGroupCrashChild$")
			cmd.Env = append(os.Environ(), "NET117_CRASH_MODE="+mode, "NET117_CRASH_DIR="+dir)
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			cmd.Stderr = cmd.Stdout
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
			scanner := bufio.NewScanner(stdout)
			ready := false
			for scanner.Scan() {
				if strings.Contains(scanner.Text(), "NET117_BEFORE_SYNC") {
					ready = true
					break
				}
			}
			if !ready {
				t.Fatal("child did not reach pre-fsync boundary")
			}
			if err := cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = cmd.Wait()
			target := mustDurableStore(t, DurableStoreConfig{Dir: dir, NodeID: "reader"})
			defer target.Close()
			if e, ok, err := target.Get(context.Background(), "confirmed"); err != nil || !ok || string(e.Value) != "seed" {
				t.Fatalf("confirmed data lost: %v %v", ok, err)
			}
			entries, err := target.ListEntries(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			n := len(entries) - 1
			if n != 0 && n != 4 {
				t.Fatalf("partial group after process kill: %d", n)
			}
			if mode == "torn" && n != 0 {
				t.Fatal("torn group recovered")
			}
		})
	}
}

func TestDurableApplyGroupCompletesWireBatchAtomically(t *testing.T) {
	ctx := context.Background()
	source, _ := NewMemoryStore(MemoryStoreConfig{NodeID: "writer"})
	mutations := make([]BatchMutation, durableApplyGroupLimit)
	for i := range mutations {
		mutations[i] = BatchMutation{Key: fmt.Sprint(i), Value: []byte("member")}
	}
	entries, err := source.PutBatch(ctx, mutations)
	if err != nil {
		t.Fatal(err)
	}
	target := mustDurableStore(t, DurableStoreConfig{Dir: t.TempDir(), NodeID: "reader"})
	defer target.Close()
	if _, err := target.Apply(ctx, manifestEntry(entries[0].Batch)); err != nil {
		t.Fatal(err)
	}
	// Only wire references enter the concurrent group; the manifest is known.
	wire := batchWire(t, entries)
	notices := make(chan int, 1)
	target.ObserveChanges(func(c Change) {
		shown, err := target.ListEntries(ctx)
		if err != nil {
			notices <- -1
			return
		}
		if len(c.Entries) != len(entries) {
			notices <- -1
			return
		}
		notices <- len(shown)
	})
	results := enqueueApplyGroup(t, target, wire)
	for range wire {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if got := <-notices; got != len(entries) {
		t.Fatalf("observer saw partial batch: %d", got)
	}
	select {
	case <-notices:
		t.Fatal("batch notified more than once")
	default:
	}
}
