package observation

import (
	"time"

	"github.com/outpostos/OutpostNet/pkg/peer"
	observationv1alpha1 "github.com/outpostos/OutpostRange/gen/go/outpostrange/observation/v1alpha1"
)

// UpdatePeerConnections publishes native connection state in the existing Range
// metric timeline. Durations are the latest completed setup/recovery, in seconds;
// Prometheus histograms retain the distribution of all completed connections.
func (r *Reporter) UpdatePeerConnections(samples []peer.ConnectionSample) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range samples {
		ready := 0.
		if s.Ready {
			ready = 1
		}
		for _, v := range []struct {
			name  string
			value float64
		}{
			{"net_peer_connection_ready", ready},
			{"net_peer_path_usable_timestamp_seconds", unixTimestamp(s.PathUsableAt)},
			{"net_peer_route_selected_timestamp_seconds", unixTimestamp(s.RouteSelectedAt)},
			{"net_peer_agent_listening_timestamp_seconds", unixTimestamp(s.AgentListeningAt)},
			{"net_peer_ready_timestamp_seconds", unixTimestamp(s.ReadyAt)},
			{"net_peer_connection_setups_total", float64(s.Setups)},
			{"net_peer_connection_setup_seconds", s.Setup.Seconds()},
			{"net_peer_connection_recovery_seconds", s.Recovery.Seconds()},
			{"net_peer_reconnects_total", float64(s.Reconnects)},
			{"net_peer_connection_failures_total", float64(s.Failures)},
		} {
			value := v.value
			r.log.Append(&observationv1alpha1.Event{Body: &observationv1alpha1.Event_MetricSample{MetricSample: &observationv1alpha1.MetricSample{Name: v.name, Value: &value, Labels: map[string]string{"peer_node_id": s.Peer}}}})
		}
	}
}

func unixTimestamp(at time.Time) float64 {
	if at.IsZero() {
		return 0
	}
	return float64(at.UnixNano()) / 1e9
}
