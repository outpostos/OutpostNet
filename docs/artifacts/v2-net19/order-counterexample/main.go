// Command order-counterexample reproduces a spec conflict, not a batch
// implementation. Run: go run ./docs/artifacts/v2-net19/order-counterexample
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/outpostos/OutpostNet/pkg/state"
)

func main() {
	ctx := context.Background()
	s, err := state.NewMemoryStore(state.MemoryStoreConfig{NodeID: "writer"})
	if err != nil {
		log.Fatal(err)
	}
	// Stand in for the members of two disjoint writer commits. No batch API
	// is claimed here: the point is the existing transport's arrival order.
	for _, key := range []string{"z/1", "z/2", "a/1", "a/2"} {
		if _, err := s.Put(ctx, key, []byte(key)); err != nil {
			log.Fatal(err)
		}
	}
	start := ""
	req := state.PullRequest{StartKey: &start, Limit: 2}
	first, err := s.DigestDiffPage(ctx, req, state.PullResponse{})
	if err != nil {
		log.Fatal(err)
	}
	if len(first.Entries) != 2 || first.Entries[0].Key != "a/1" || first.Entries[1].Key != "a/2" || !first.More {
		log.Fatalf("unexpected first page: %+v", first)
	}
	fmt.Printf("writer commit order: B1={z/1,z/2}, B2={a/1,a/2}\n")
	fmt.Printf("first digest page: {%s,%s}; more=%v\n", first.Entries[0].Key, first.Entries[1].Key, first.More)
	fmt.Println("partition before next page: complete(B1)=false; complete(B2)=true")
	received := make(map[string]bool)
	for _, entry := range first.Entries {
		received[entry.Key] = true
	}
	completeB1 := received["z/1"] && received["z/2"]
	completeB2 := received["a/1"] && received["a/2"]
	valid := 0
	for _, b1Visible := range []bool{false, true} {
		for _, b2Visible := range []bool{false, true} {
			var violated string
			switch {
			case b1Visible:
				violated = "D1.2: B1 has no received members"
			case !b2Visible:
				violated = "A1/D2: complete B2 remains invisible without further input"
			default:
				violated = "D1.3: B2 visible before B1"
			}
			fmt.Printf("visible(B1)=%v visible(B2)=%v -> %s\n", b1Visible, b2Visible, violated)
			noEarlyPublication := !b1Visible || completeB1
			boundedVisibility := !completeB2 || b2Visible
			writerOrder := !b2Visible || b1Visible
			if noEarlyPublication && boundedVisibility && writerOrder {
				valid++
			}
		}
	}
	if valid != 0 {
		log.Fatal("counterexample unexpectedly has a valid publication state")
	}
	fmt.Println("valid publication states under the literal requirements: 0")
}
