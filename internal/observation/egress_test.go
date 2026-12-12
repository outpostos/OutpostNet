package observation

import (
	"github.com/outpostos/OutpostNet/pkg/peer"
	"testing"
	"time"
)

func TestEgressCountersUseObservationEvents(t *testing.T) {
	r := testReporter(32)
	start := r.Log().CurrentSeq()
	r.UpdateEgress([]peer.EgressSample{{Peer: "b", Class: peer.P1, Bytes: 1234, BytesWhileP1Backlogged: 1000, Messages: 5, Chunks: 8, P1SubmittedIneligible: 300 * time.Millisecond, P1SubmittedIneligibleMax: 200 * time.Millisecond}})
	events, _, cancel, err := r.Log().SubscribeAfter(start)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	found := map[string]float64{}
	for _, e := range events {
		m := e.GetMetricSample()
		if m.GetName() == "net_egress_queued_bytes" || m.GetName() == "net_egress_queued_bytes_high_water" {
			continue // Peer gauges are verified separately below.
		}
		if m.GetLabels()["peer_node_id"] != "b" || m.GetLabels()["class"] != "P1" {
			t.Fatal(m)
		}
		found[m.GetName()] = m.GetValue()
	}
	if found["net_egress_p1_submitted_ineligible_nanoseconds_total"] != 300000000 || found["net_egress_p1_submitted_ineligible_nanoseconds_max"] != 200000000 {
		t.Fatal(found)
	}
	if found["net_egress_bytes_total"] != 1234 || found["net_egress_bytes_while_p1_backlogged_total"] != 1000 || found["net_egress_messages_total"] != 5 || found["net_egress_chunks_total"] != 8 {
		t.Fatal(found)
	}
}

func TestEgressQueueGaugesUsePeerObservationEvents(t *testing.T) {
	r := testReporter(64)
	start := r.Log().CurrentSeq()
	r.UpdateEgress([]peer.EgressSample{
		{Peer: "b", Class: peer.P1, QueuedBytes: 100, QueuedBytesHighWater: 300},
		{Peer: "b", Class: peer.P2, QueuedBytes: 100, QueuedBytesHighWater: 300},
		{Peer: "c", Class: peer.P3, QueuedBytes: 7, QueuedBytesHighWater: 11},
	})
	// A later zero is an explicit gauge sample, not an omitted counter.
	r.UpdateEgress([]peer.EgressSample{{Peer: "b", Class: peer.P1}})
	events, _, cancel, err := r.Log().SubscribeAfter(start)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	found := map[string][]float64{}
	for _, e := range events {
		m := e.GetMetricSample()
		if m.GetName() != "net_egress_queued_bytes" && m.GetName() != "net_egress_queued_bytes_high_water" {
			continue
		}
		if len(m.GetLabels()) != 1 || m.GetValue() < 0 {
			t.Fatalf("queue gauge must have only a peer label: %+v", m)
		}
		key := m.GetLabels()["peer_node_id"] + "/" + m.GetName()
		found[key] = append(found[key], m.GetValue())
	}
	for key, want := range map[string][]float64{
		"b/net_egress_queued_bytes":            {100, 0},
		"b/net_egress_queued_bytes_high_water": {300, 0},
		"c/net_egress_queued_bytes":            {7},
		"c/net_egress_queued_bytes_high_water": {11},
	} {
		got := found[key]
		if len(got) != len(want) {
			t.Fatalf("%s: got %v, want %v (one gauge per peer per sample)", key, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: got %v, want %v", key, got, want)
			}
		}
	}
}

func TestEgressServiceBacklogObservation(t *testing.T) {
	r := testReporter(64)
	start := r.Log().CurrentSeq()
	r.UpdateEgress([]peer.EgressSample{{Peer: "b", Class: peer.P2, Services: []peer.EgressServiceSample{
		{Service: "mesh.state", EligibleBacklog: 250 * time.Millisecond, BytesWhileEligible: 7},
		{Service: "idle", EligibleBacklog: time.Second},
	}}})
	events, _, cancel, err := r.Log().SubscribeAfter(start)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	found := map[string]float64{}
	for _, e := range events {
		m := e.GetMetricSample()
		if m.GetLabels()["service"] == "" {
			continue
		}
		if len(m.GetLabels()) != 3 || m.GetLabels()["peer_node_id"] != "b" || m.GetLabels()["class"] != "P2" {
			t.Fatal(m)
		}
		found[m.GetLabels()["service"]+"/"+m.GetName()] = m.GetValue()
	}
	for key, want := range map[string]float64{
		"mesh.state/net_egress_service_eligible_backlog_nanoseconds_total": 250000000,
		"mesh.state/net_egress_service_bytes_while_eligible_total":         7,
		"idle/net_egress_service_eligible_backlog_nanoseconds_total":       1000000000,
		"idle/net_egress_service_bytes_while_eligible_total":               0,
	} {
		got, ok := found[key]
		if !ok || got != want {
			t.Fatalf("%s: got %v (present %v), want %v", key, got, ok, want)
		}
	}
}
