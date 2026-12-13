package observation

import (
	"github.com/outpostos/OutpostNet/pkg/peer"
	observationv1alpha1 "github.com/outpostos/OutpostRange/gen/go/outpostrange/observation/v1alpha1"
	"strconv"
)

// UpdateEgress emits transport counters and queue gauges on the existing local
// MetricSample timeline. Counters reset with the agent process epoch.
func (r *Reporter) UpdateEgress(samples []peer.EgressSample) {
	r.mu.Lock()
	defer r.mu.Unlock()
	seenPeers := make(map[string]bool)
	for _, s := range samples {
		for _, service := range s.Services {
			for _, v := range []struct {
				name  string
				value uint64
			}{
				{"net_egress_service_eligible_backlog_nanoseconds_total", uint64(service.EligibleBacklog)},
				{"net_egress_service_bytes_while_eligible_total", service.BytesWhileEligible},
			} {
				value := float64(v.value)
				r.log.Append(&observationv1alpha1.Event{Body: &observationv1alpha1.Event_MetricSample{MetricSample: &observationv1alpha1.MetricSample{Name: v.name, Value: &value, Labels: map[string]string{"peer_node_id": s.Peer, "class": "P" + strconv.Itoa(int(s.Class)), "service": service.Service}}}})
			}
		}
		// Queue gauges aggregate classes; emit them once per peer, with no class
		// label, so consumers cannot accidentally sum duplicated peer totals.
		if !seenPeers[s.Peer] {
			seenPeers[s.Peer] = true
			for _, v := range []struct {
				name  string
				value uint64
			}{
				{"net_egress_queued_bytes", s.QueuedBytes},
				{"net_egress_queued_bytes_high_water", s.QueuedBytesHighWater},
			} {
				value := float64(v.value)
				r.log.Append(&observationv1alpha1.Event{Body: &observationv1alpha1.Event_MetricSample{MetricSample: &observationv1alpha1.MetricSample{Name: v.name, Value: &value, Labels: map[string]string{"peer_node_id": s.Peer}}}})
			}
		}
		for _, v := range []struct {
			name  string
			value uint64
		}{
			{"net_egress_bytes_total", s.Bytes},
			{"net_egress_bytes_while_p1_backlogged_total", s.BytesWhileP1Backlogged},
			{"net_egress_messages_total", s.Messages},
			{"net_egress_chunks_total", s.Chunks},
			{"net_egress_failures_total", s.Failures},
			{"net_egress_p0_downgraded_total", s.Downgraded},
			{"net_egress_p1_submitted_ineligible_nanoseconds_total", uint64(s.P1SubmittedIneligible)},
			{"net_egress_p1_submitted_ineligible_nanoseconds_max", uint64(s.P1SubmittedIneligibleMax)},
		} {
			value := float64(v.value)
			r.log.Append(&observationv1alpha1.Event{Body: &observationv1alpha1.Event_MetricSample{MetricSample: &observationv1alpha1.MetricSample{Name: v.name, Value: &value, Labels: map[string]string{"peer_node_id": s.Peer, "class": "P" + strconv.Itoa(int(s.Class))}}}})
		}
	}
}
