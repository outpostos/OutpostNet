package agent

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/agentconfig"
	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

// Membership removal closes the real QUIC path; replacing membership restores
// it. No business request is needed to establish either resident session.
func TestPeerResidentMembershipRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "net-resident-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ca, key, err := tlsutil.GenerateCA(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := tls.X509KeyPair(ca, key)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, ca, 0600); err != nil {
		t.Fatal(err)
	}
	disabled := false
	config := func(node string) *agentconfig.Config {
		cert, key, err := tlsutil.IssueNode(issuer, node, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		certPath, keyPath := filepath.Join(dir, node+".pem"), filepath.Join(dir, node+".key")
		if err := os.WriteFile(certPath, cert, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keyPath, key, 0600); err != nil {
			t.Fatal(err)
		}
		return &agentconfig.Config{NodeID: node, HealthAddr: loopbackAny, Metrics: agentconfig.MetricsConfig{Addr: loopbackAny}, Persistence: agentconfig.PersistenceConfig{Enabled: &disabled}, Management: agentconfig.ManagementConfig{SocketPath: filepath.Join(dir, node+".mgmt")}, TLS: agentconfig.TLSConfig{CAFile: caPath, CertFile: certPath, KeyFile: keyPath}, Tunnels: []agentconfig.TunnelConfig{{Role: "server", ListenAddr: loopbackAny}}, PeerTransport: agentconfig.PeerTransportConfig{SocketPath: filepath.Join(dir, node+".sock")}}
	}
	var calls atomic.Int64
	hostPath := filepath.Join(dir, "host.sock")
	host, err := peer.ListenUnix(ctx, hostPath, func(_ context.Context, r peer.Request) ([]byte, error) { calls.Add(1); return []byte(r.Source), nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bc := config("b")
	bc.PeerTransport.Endpoints = map[string]string{"echo": hostPath}
	b := runAgent(t, New(bc, logger))
	ac := config("a")
	ac.Egress = peer.EgressConfig{P0Sources: []string{"echo"}, P0BurstBytes: 4096}
	a := runAgent(t, New(ac, logger))
	directory := NewPeerDirectory("a", a.tunnels, logger)
	membership := []Peer{{NodeID: "b", Addr: residentSixMbitLink(t, tunnelServerAddr(t, b, 0))}}
	if err := directory.Replace(ctx, membership); err != nil {
		t.Fatal(err)
	}
	wait := func(ready bool, setups uint64) peer.ConnectionSample {
		t.Helper()
		for {
			for _, s := range a.tunnels.PeerConnectionSamples() {
				if s.Peer == "b" && s.Ready == ready && s.Setups >= setups {
					return s
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal("resident readiness", ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
	}
	initial := wait(true, 1)
	if calls.Load() != 0 {
		t.Fatal("setup invoked business host")
	}
	wire := peer.NewSocketClient(ac.PeerTransport.SocketPath)
	first := time.Now()
	out, err := wire.Message(ctx, "b", "echo", peer.P0, []byte("first"))
	firstElapsed := time.Since(first)
	if err != nil || string(out) != "a" || firstElapsed > 500*time.Millisecond {
		t.Fatal("first P0", string(out), err, time.Since(first))
	}
	if err := directory.Replace(ctx, nil); err != nil {
		t.Fatal(err)
	}
	wait(false, 1)
	type result struct {
		out []byte
		err error
		at  time.Time
	}
	done := make(chan result, 1)
	go func() {
		out, err := wire.Message(ctx, "b", "echo", peer.P0, []byte("queued"))
		done <- result{out: out, err: err, at: time.Now()}
	}()
	select {
	case r := <-done:
		t.Fatal("unreachable peer returned a result", r)
	case <-time.After(30 * time.Millisecond):
	}
	restored := time.Now()
	if err := directory.Replace(ctx, membership); err != nil {
		t.Fatal(err)
	}
	recovered := wait(true, 2)
	wall := recovered.ReadyAt.Sub(restored)
	if wall > 2*time.Second || recovered.Reconnects != 1 {
		t.Fatal("connection recovery bound", wall, recovered)
	}
	var readyToResponse time.Duration
	select {
	case r := <-done:
		readyToResponse = r.at.Sub(recovered.ReadyAt)
		if readyToResponse < 0 || readyToResponse > 500*time.Millisecond {
			t.Fatal("sendable queued P0 exceeded 500ms", readyToResponse)
		}
		if r.err != nil || string(r.out) != "a" {
			t.Fatal("queued P0", r)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("sendable queued P0 exceeded 500ms")
	}
	payload, _ := json.Marshal(map[string]any{"bytes_per_second": 750000, "udp_ip_overhead_bytes": 28, "first_p0_ns": firstElapsed.Nanoseconds(), "initial_setup_ns": initial.Setup.Nanoseconds(), "setup_ns": recovered.Setup.Nanoseconds(), "native_recovery_ns": recovered.Recovery.Nanoseconds(), "link_recovery_to_ready_ns": wall.Nanoseconds(), "ready_to_response_ns": readyToResponse.Nanoseconds(), "reconnects": recovered.Reconnects})
	t.Logf("NET-111 recovery %s", payload)
}
