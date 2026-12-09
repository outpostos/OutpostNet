package agentconfig

import "testing"

func TestPeerTransportRequiresCertificatesAndUsableRoutes(t *testing.T) {
	base := func() *Config {
		return &Config{NodeID: "a", TLS: TLSConfig{CAFile: "group.pem", CertFile: "a.pem", KeyFile: "a.key"}, Tunnels: []TunnelConfig{{Role: "server", ListenAddr: "127.0.0.1:0"}, {Role: "client", RemoteRegion: "relay", RemoteAddr: "127.0.0.1:4242"}}, PeerTransport: PeerTransportConfig{SocketPath: "peer.sock", Routes: map[string]string{"b": "relay"}}}
	}
	if err := ValidateConfig(base()); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*Config)
	}{
		{"legacy", func(c *Config) { c.TLS = TLSConfig{} }},
		{"no-reverse-table", func(c *Config) { c.Tunnels = c.Tunnels[1:] }},
		{"unknown-route", func(c *Config) { c.PeerTransport.Routes["b"] = "missing" }},
		{"missing-endpoint", func(c *Config) { c.PeerTransport.Endpoints = map[string]string{"mesh.state": ""} }},
		{"socket-collision", func(c *Config) { c.Management.SocketPath = c.PeerTransport.SocketPath }},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := base()
			test.mutate(cfg)
			if err := ValidateConfig(cfg); err == nil {
				t.Fatal("invalid peer configuration accepted")
			}
		})
	}
}

func TestPeerExchangeTimeoutConfiguration(t *testing.T) {
	cfg, err := ParseConfig([]byte("egress:\n  no_progress_timeout: 45s\n  exchange_timeout: 15m\ntunnels:\n  - role: server\n    listen_addr: '127.0.0.1:4242'\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Egress.NoProgressTimeout.String() != "45s" || cfg.Egress.ExchangeTimeout.String() != "15m0s" {
		t.Fatalf("timeouts=%+v", cfg.Egress)
	}
	for _, field := range []string{"no_progress_timeout", "exchange_timeout"} {
		if _, err := ParseConfig([]byte("egress:\n  " + field + ": -1s\ntunnels:\n  - role: server\n    listen_addr: '127.0.0.1:4242'\n")); err == nil {
			t.Fatalf("accepted negative %s", field)
		}
	}
}
