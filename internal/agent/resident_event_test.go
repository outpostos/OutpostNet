package agent

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/agentconfig"
	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

func recoveryConfigFactory(t *testing.T) func(string) *agentconfig.Config {
	t.Helper()
	dir, err := os.MkdirTemp("", "net129-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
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
	return func(node string) *agentconfig.Config {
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
}

// Configured relay routing must remain usable when a direct membership link
// to the same destination fails. Every UDP hop includes a 6 Mbit/s shaper.
func TestPeerResidentRelayFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	config := recoveryConfigFactory(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	b := runAgent(t, New(config("b"), logger))
	rc := config("r")
	rc.Tunnels = append(rc.Tunnels, agentconfig.TunnelConfig{Role: "client", RemoteRegion: "b", RemoteAddr: residentSixMbitLink(t, tunnelServerAddr(t, b, 0))})
	rc.Relays = []agentconfig.RelayConfig{{Service: peer.TunnelService("b"), FromRegion: "a", ToRegion: "b", MaxHops: 3}}
	relay := runAgent(t, New(rc, logger))
	ac := config("a")
	ac.Tunnels = append(ac.Tunnels, agentconfig.TunnelConfig{Role: "client", RemoteRegion: "relay", RemoteAddr: residentSixMbitLink(t, tunnelServerAddr(t, relay, 0))})
	ac.PeerTransport.Routes = map[string]string{"b": "relay"}
	a := runAgent(t, New(ac, logger))
	if err := a.tunnels.AddOrUpdatePeerClient(ctx, "b", residentSixMbitLink(t, tunnelServerAddr(t, b, 0))); err != nil {
		t.Fatal(err)
	}
	// Leave the failed direct link in membership, as in a direct-path outage.
	direct, _ := a.tunnels.DynamicClient("b")
	direct.Close()
	start := time.Now()
	for {
		usable := a.residentPeers()["b"]
		for _, s := range a.tunnels.PeerConnectionSamples() {
			if usable && s.Peer == "b" && s.Ready {
				if s.Route != "relay:relay" || s.PathUsableAt.IsZero() || s.RouteSelectedAt.IsZero() || s.ReadyAt.Sub(s.RouteSelectedAt) > 2*time.Second {
					t.Fatalf("relay native start/readiness: %+v", s)
				}
				data, _ := json.Marshal(s)
				t.Logf("NET-129 relay %s", data)
				return
			}
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("relay available but resident not ready: usable=%v samples=%+v", usable, a.tunnels.PeerConnectionSamples())
		}
		time.Sleep(time.Millisecond)
	}
}

// A real SIGKILL does not send QUIC CONNECTION_CLOSE. Keep the surviving
// agent and its membership intact and measure from the restarted listener.
func TestPeerResidentAgentRestart(t *testing.T) {
	for _, restart := range []string{"dialer", "acceptor"} {
		t.Run(restart, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			config := recoveryConfigFactory(t)
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			bc := config("b")
			b := &peerProcess{config: filepath.Join(filepath.Dir(bc.Management.SocketPath), "b.yaml"), cfg: bc}
			t.Cleanup(b.kill)
			bAddr := b.start(t)
			bc.Tunnels[0].ListenAddr = bAddr
			ac := config("a")
			ac.Tunnels = append(ac.Tunnels, agentconfig.TunnelConfig{Role: "client", RemoteRegion: "b", RemoteAddr: residentSixMbitLink(t, bAddr)})
			ac.PeerTransport.Routes = map[string]string{"b": "b"}
			if restart == "dialer" {
				a := &peerProcess{config: filepath.Join(filepath.Dir(ac.Management.SocketPath), "a.yaml"), cfg: ac}
				t.Cleanup(a.kill)
				a.start(t)
				waitNativeReady(t, ctx, ac.Management.SocketPath, "b", time.Time{})
				a.kill()
				a.start(t)
				s := waitNativeReady(t, ctx, ac.Management.SocketPath, "b", time.Time{})
				if s.AgentListeningAt.IsZero() || s.ReadyAt.Before(s.AgentListeningAt) || s.ReadyAt.Sub(s.AgentListeningAt) > 2*time.Second {
					t.Fatalf("listening to ready exceeded 2s: %+v", s)
				}
				data, _ := json.Marshal(s)
				t.Logf("NET-129 restart dialer %s", data)
			} else {
				a := runAgent(t, New(ac, logger))
				waitNativeReady(t, ctx, ac.Management.SocketPath, "b", time.Time{})
				b.kill()
				before := time.Now()
				b.start(t)
				s := waitNativeReady(t, ctx, bc.Management.SocketPath, "a", before)
				if s.AgentListeningAt.IsZero() || s.ReadyAt.Before(s.AgentListeningAt) || s.ReadyAt.Sub(s.AgentListeningAt) > 2*time.Second {
					t.Fatalf("listening to ready exceeded 2s: %+v; source=%+v", s, a.tunnels.PeerConnectionSamples())
				}
				data, _ := json.Marshal(s)
				t.Logf("NET-129 restart acceptor %s", data)
			}
		})
	}
}

func waitNativeReady(t *testing.T, ctx context.Context, socket, node string, after time.Time) peer.ConnectionSample {
	t.Helper()
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://agent/v1/peer-connections", nil)
		resp, err := client.Do(req)
		if err == nil {
			var samples []peer.ConnectionSample
			err = json.NewDecoder(resp.Body).Decode(&samples)
			resp.Body.Close()
			if err == nil {
				for _, s := range samples {
					if s.Peer == node && s.Ready && s.ReadyAt.After(after) {
						return s
					}
				}
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("resident not ready within 3s after listener started", node)
	return peer.ConnectionSample{}
}
