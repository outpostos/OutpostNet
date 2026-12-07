package observation

import (
	"github.com/outpostos/OutpostNet/pkg/peer"
	"testing"
)

func TestEgressCountersUseObservationEvents(t *testing.T) {
	r := testReporter(32)
	start := r.Log().CurrentSeq()
	r.UpdateEgress([]peer.EgressSample{{Peer: "b", Class: peer.P1, Bytes: 1234, BytesWhileP1Backlogged: 1000, Messages: 5, Chunks: 8}})
	events, _, cancel, err := r.Log().SubscribeAfter(start)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	found := map[string]float64{}
	for _, e := range events {
		m := e.GetMetricSample()
		if m.GetLabels()["peer_node_id"] != "b" || m.GetLabels()["class"] != "P1" {
			t.Fatal(m)
		}
		found[m.GetName()] = m.GetValue()
	}
	if found["net_egress_bytes_total"] != 1234 || found["net_egress_bytes_while_p1_backlogged_total"] != 1000 || found["net_egress_messages_total"] != 5 || found["net_egress_chunks_total"] != 8 {
		t.Fatal(found)
	}
}
