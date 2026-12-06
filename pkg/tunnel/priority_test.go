package tunnel_test

import (
	"bytes"
	"github.com/outpostos/OutpostNet/pkg/tunnel"
	"testing"
)

func TestPriorityHeaderPreservesClassesAcrossRelay(t *testing.T) {
	for a := uint8(0); a < 4; a++ {
		for b := uint8(0); b < 4; b++ {
			var buf bytes.Buffer
			if err := tunnel.WriteClassHeader(&buf, "outpost.peer.b", 2, a, b); err != nil {
				t.Fatal(err)
			}
			h, err := tunnel.ReadStreamHeader(&buf)
			if err != nil || h.Class == nil || *h.Class != a || h.ReplyClass == nil || *h.ReplyClass != b || h.HopCount != 2 {
				t.Fatalf("header %+v: %v", h, err)
			}
		}
	}
}
