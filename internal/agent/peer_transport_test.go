package agent

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/outpostos/OutpostNet/pkg/agentconfig"
	"github.com/outpostos/OutpostNet/pkg/delivery"
	"github.com/outpostos/OutpostNet/pkg/peer"
	"github.com/outpostos/OutpostNet/pkg/state"
	"github.com/outpostos/OutpostNet/pkg/tunnel/tlsutil"
)

func TestPeerAgentProcess(t *testing.T) {
	config := os.Getenv("OUTPOSTNET_PEER_PROCESS_CONFIG")
	if config == "" {
		return
	}
	cfg, err := agentconfig.LoadConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	a := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	go func() {
		for {
			if a.BoundAddrs().Health != nil {
				a.mu.Lock()
				ready := a.ready
				a.mu.Unlock()
				if ready {
					data, _ := json.Marshal(a.BoundAddrs().TunnelServers[0].String())
					_ = os.WriteFile(config+".ready", data, 0600)
					return
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()
	if err = a.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
}

type peerProcess struct {
	cmd    *exec.Cmd
	config string
	cfg    *agentconfig.Config
}

func (p *peerProcess) kill() {
	if p.cmd != nil {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
		p.cmd = nil
	}
}
func (p *peerProcess) start(t *testing.T) string {
	t.Helper()
	data, err := agentconfig.MarshalConfig(p.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(p.config, data, 0600); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(p.config + ".ready")
	_ = os.Remove(p.cfg.PeerTransport.SocketPath)
	_ = os.Remove(p.cfg.Management.SocketPath)
	p.cmd = exec.Command(os.Args[0], "-test.run=^TestPeerAgentProcess$")
	p.cmd.Env = append(os.Environ(), "OUTPOSTNET_PEER_PROCESS_CONFIG="+p.config)
	if err = p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(p.config + ".ready")
		if err == nil {
			var addr string
			if json.Unmarshal(b, &addr) == nil {
				return addr
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("peer agent did not become ready")
	return ""
}

// The hosts and their durable directories stay alive while real agent subprocesses
// are SIGKILLed. A and B have no direct QUIC connection: every exchange uses R.
func TestPeerRelayAgentKillPreservesStoreCursorAndDurableDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "net5-")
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
	_ = os.WriteFile(caPath, ca, 0600)
	disabled := false
	makeProcess := func(node string) *peerProcess {
		cert, key, err := tlsutil.IssueNode(issuer, node, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		certPath, keyPath := filepath.Join(dir, node+".pem"), filepath.Join(dir, node+".key")
		_ = os.WriteFile(certPath, cert, 0600)
		_ = os.WriteFile(keyPath, key, 0600)
		p := &peerProcess{config: filepath.Join(dir, node+".yaml"), cfg: &agentconfig.Config{NodeID: node, HealthAddr: loopbackAny, Metrics: agentconfig.MetricsConfig{Addr: loopbackAny}, Persistence: agentconfig.PersistenceConfig{Enabled: &disabled}, Management: agentconfig.ManagementConfig{SocketPath: filepath.Join(dir, node+".mgmt")}, TLS: agentconfig.TLSConfig{CAFile: caPath, CertFile: certPath, KeyFile: keyPath}, Tunnels: []agentconfig.TunnelConfig{{Role: "server", ListenAddr: loopbackAny}}, PeerTransport: agentconfig.PeerTransportConfig{SocketPath: filepath.Join(dir, node+".sock")}}}
		t.Cleanup(p.kill)
		return p
	}
	b := makeProcess("b")
	b.cfg.PeerTransport.Endpoints = map[string]string{"mesh.state": filepath.Join(dir, "host.sock"), "mesh.delivery": filepath.Join(dir, "host.sock"), "echo": filepath.Join(dir, "host.sock")}
	bAddr := b.start(t)
	relay := makeProcess("r")
	relay.cfg.Tunnels = append(relay.cfg.Tunnels, agentconfig.TunnelConfig{Role: "client", RemoteRegion: "b", RemoteAddr: bAddr})
	relay.cfg.Relays = []agentconfig.RelayConfig{{Service: peer.TunnelService("b"), FromRegion: "a", ToRegion: "b", MaxHops: 3}}
	relayAddr := relay.start(t)
	a := makeProcess("a")
	a.cfg.Tunnels = append(a.cfg.Tunnels, agentconfig.TunnelConfig{Role: "client", RemoteRegion: "relay", RemoteAddr: relayAddr})
	a.cfg.PeerTransport.Routes = map[string]string{"b": "relay"}
	a.start(t)
	socket := peer.NewSocketClient(a.cfg.PeerTransport.SocketPath)
	wire, err := state.NewPeerSyncer(state.PeerSyncerConfig{NodeID: "a", Service: "mesh.state", Transport: socket})
	if err != nil {
		t.Fatal(err)
	}
	source, err := state.NewDurableStore(state.DurableStoreConfig{NodeID: "a", Dir: filepath.Join(dir, "state-a")})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	target, err := state.NewDurableStore(state.DurableStoreConfig{NodeID: "b", Dir: filepath.Join(dir, "state-b")})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	engine, err := state.NewGossipEngine(state.GossipConfig{NodeID: "a", Store: source, Syncer: wire, PeerProvider: state.NewStaticPeerProvider([]string{"b"}), BackoffBase: time.Millisecond, BackoffMax: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	status := func() state.ReplicationStatus {
		s, err := engine.ReplicationStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	receiver, err := state.NewGossipEngine(state.GossipConfig{NodeID: "b", Store: target, Syncer: wire})
	if err != nil {
		t.Fatal(err)
	}
	stateHandler, err := state.NewPeerHandler(state.PeerHandlerConfig{NodeID: "b", Engine: receiver})
	if err != nil {
		t.Fatal(err)
	}
	deliveryWire, err := delivery.NewPeerTransport(delivery.PeerTransportConfig{NodeID: "a", Service: "mesh.delivery", Transport: socket, PeerProvider: state.NewStaticPeerProvider([]string{"b"})})
	if err != nil {
		t.Fatal(err)
	}
	out, err := delivery.NewOutbox(delivery.Config{NodeID: "a", Dir: filepath.Join(dir, "out"), Transport: deliveryWire, RetryMin: time.Millisecond, RetryMax: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	in, err := delivery.NewInbox(delivery.Config{NodeID: "b", Dir: filepath.Join(dir, "in")})
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	deliveryHandler, err := delivery.NewPeerHandler(delivery.PeerHandlerConfig{NodeID: "b", Inbox: in})
	if err != nil {
		t.Fatal(err)
	}
	type gateState struct {
		cut     int32
		entered chan string
		release chan struct{}
	}
	var current atomic.Pointer[gateState]
	host, err := peer.ListenUnix(ctx, filepath.Join(dir, "host.sock"), func(ctx context.Context, r peer.Request) ([]byte, error) {
		if r.Source != "a" {
			return nil, fmt.Errorf("source was not authenticated end to end")
		}
		var h peer.MessageHandler
		if r.Service == "mesh.state" {
			h = stateHandler
		} else {
			h = deliveryHandler
		}
		gate := current.Load()
		if gate != nil && gate.cut == 1 {
			gate.entered <- r.Service
			select {
			case <-gate.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		result, err := h(ctx, r)
		if gate != nil && gate.cut == 2 {
			gate.entered <- r.Service
			select {
			case <-gate.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return result, err
	}, func(ctx context.Context, r peer.Request) (io.ReadWriteCloser, error) {
		a, b := net.Pipe()
		go func() {
			defer b.Close()
			buf := make([]byte, 4)
			if _, err := io.ReadFull(b, buf); err == nil {
				_, _ = b.Write(buf)
			}
		}()
		return a, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	// Both shapes share the existing QUIC and relay path.
	stream, err := socket.OpenStream(ctx, "b", "echo", peer.P2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stream.Write([]byte("echo")); err != nil {
		t.Fatal(err)
	}
	echo := make([]byte, 4)
	if _, err = io.ReadFull(stream, echo); err != nil || string(echo) != "echo" {
		t.Fatalf("stream %q %v", echo, err)
	}
	stream.Close()
	for _, cut := range []int32{1, 2} {
		gate := &gateState{cut: cut, entered: make(chan string, 4), release: make(chan struct{})}
		current.Store(gate)
		_, err = source.PutBatch(ctx, []state.BatchMutation{{Key: fmt.Sprintf("%d/a", cut), Value: []byte("one")}, {Key: fmt.Sprintf("%d/b", cut), Value: []byte("two")}})
		if err != nil {
			t.Fatal(err)
		}
		ids := make([]delivery.MessageID, 20)
		for i := range ids {
			ids[i], err = out.Send(ctx, delivery.Envelope{DestinationNodeID: "b", Mailbox: "outpostos.mesh.tasks", Category: "TaskMirror/v1", Payload: []byte(fmt.Sprintf("task/%d/%d", cut, i)), ExpiryTime: time.Now().Add(time.Hour)})
			if err != nil {
				t.Fatal(err)
			}
		}
		before := status().Peers[0].AcknowledgedPosition
		done := make(chan error, 2)
		go func() { done <- engine.SyncOnce(ctx) }()
		go func() { done <- out.Flush(ctx) }()
		for i := 0; i < 2; i++ {
			select {
			case <-gate.entered:
			case <-ctx.Done():
				t.Fatal("requests did not reach remote host")
			}
		}
		a.kill()
		for i := 0; i < 2; i++ {
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("agent bytes became an ack")
				}
			case <-ctx.Done():
				t.Fatal("kill failed to interrupt request")
			}
		}
		if status().Peers[0].AcknowledgedPosition != before {
			t.Fatal("cursor advanced without remote ack")
		}
		for _, id := range ids {
			if status, _ := out.Status(id); status != delivery.Pending {
				t.Fatalf("unacknowledged envelope %s", status)
			}
		}
		// Local work continues while the agent is absent.
		if _, err = source.Put(ctx, fmt.Sprintf("local/%d", cut), []byte("offline")); err != nil {
			t.Fatal(err)
		}
		current.Store(nil)
		close(gate.release)
		a.start(t)
		for deadline := time.Now().Add(5 * time.Second); ; {
			_ = engine.SyncOnce(ctx)
			_ = out.Flush(ctx)
			if outStatus, _ := out.Status(ids[len(ids)-1]); outStatus == delivery.Delivered && status().Peers[0].OutboundCaughtUp {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("restart failed to catch up: %+v", status())
			}
			time.Sleep(5 * time.Millisecond)
		}
		for _, id := range ids {
			e, err := in.Receive(ctx, "outpostos.mesh.tasks")
			if err != nil || e.MessageID != id {
				t.Fatalf("lost/duplicated task envelope: %v", err)
			}
			if err = in.Ack(ctx, id); err != nil {
				t.Fatal(err)
			}
		}
	}
	got, _ := target.ListEntries(ctx)
	if len(got) != 6 {
		t.Fatalf("replication lost data: %d", len(got))
	}
}
