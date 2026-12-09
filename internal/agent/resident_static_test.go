package agent

import (
	"crypto/tls"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/agentconfig"
	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

// A static tunnel can authenticate a node without an explicit node->region
// route. D10 still requires its resident session before any business request.
func TestPeerResidentStaticIdentityBeforeBusiness(t *testing.T) {
	dir, err := os.MkdirTemp("", "net-static-")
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
		for path, data := range map[string][]byte{certPath: cert, keyPath: key} {
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		return &agentconfig.Config{NodeID: node, HealthAddr: loopbackAny, Metrics: agentconfig.MetricsConfig{Addr: loopbackAny}, Persistence: agentconfig.PersistenceConfig{Enabled: &disabled}, Management: agentconfig.ManagementConfig{SocketPath: filepath.Join(dir, node+".mgmt")}, TLS: agentconfig.TLSConfig{CAFile: caPath, CertFile: certPath, KeyFile: keyPath}, Tunnels: []agentconfig.TunnelConfig{{Role: "server", ListenAddr: loopbackAny}}, PeerTransport: agentconfig.PeerTransportConfig{SocketPath: filepath.Join(dir, node+".sock")}}
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	b := runAgent(t, New(config("b"), logger))
	ac := config("a")
	ac.Tunnels = append(ac.Tunnels, agentconfig.TunnelConfig{Role: "client", RemoteAddr: tunnelServerAddr(t, b, 0)})
	a := runAgent(t, New(ac, logger))
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, s := range a.tunnels.PeerConnectionSamples() {
			if s.Peer == "b" && s.Ready && s.Setups == 1 {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("authenticated static peer did not become resident", a.tunnels.PeerConnectionSamples())
}
