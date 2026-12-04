package state

import (
	"context"
	"testing"
)

func TestImportLocalDurableFailureDoesNotPublishOrRecover(t *testing.T) {
	for _, batch := range []bool{false, true} {
		for _, mode := range []string{"write", "short", "sync"} {
			name := "single/" + mode
			if batch {
				name = "batch/" + mode
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				fault := &logFault{}
				cfg := DurableStoreConfig{Dir: t.TempDir(), NodeID: "local", wrapLog: fault.wrap}
				s, err := NewDurableStore(cfg)
				if err != nil {
					t.Fatal(err)
				}
				fault.arm(func(f *logFault) {
					switch mode {
					case "write":
						f.failWrites = 1
					case "short":
						f.shortWrites = 1
					case "sync":
						f.failSyncs = 1
					}
				})
				notices := 0
				s.ObserveChanges(func(Change) { notices++ })
				ts := Timestamp{WallMS: 1700000000000, Logical: 11}
				if batch {
					_, err = s.ImportLocalBatch(ctx, []ImportMutation{{Key: "x", HLC: ts}, {Key: "y", Deleted: true, HLC: ts}})
				} else {
					_, err = s.ImportLocal(ctx, "x", Mutation{Value: []byte("imported")}, ts)
				}
				if err == nil {
					t.Fatal("import hid disk failure")
				}
				if view, err := s.ListEntries(ctx); err != nil || len(view) != 0 || notices != 0 {
					t.Fatalf("failed import published: %+v notices=%d err=%v", view, notices, err)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				cfg.wrapLog = nil
				s, err = NewDurableStore(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				if view, err := s.ListEntries(ctx); err != nil || len(view) != 0 {
					t.Fatalf("failed import recovered: %+v %v", view, err)
				}
			})
		}
	}
}
