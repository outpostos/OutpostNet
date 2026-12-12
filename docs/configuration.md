# Configuration Reference

OS time-source defaults, the embedding configuration API, and the mapping to
`SYNCED` / `HOLDOVER` / `UNSYNCED` are documented in
[OS time source](os-time-source.md). Agents expose `GET /v1/time` on their
management socket when `node_id` is configured.

This document covers the binary configuration options for OutpostNet.
Embedding hosts configure the state/delivery HTTP adapters separately with
`AuthMode`, `Identity`, and optional `AuthToken`; see
[HTTP node authentication](http-node-auth.md). These are library settings, not
new agent/service YAML fields.

> **v1.0 users**: Most scenarios only need `outpostnet-agent` — see the first section.

---

## outpostnet-agent

The agent is OutpostNet's core component. One binary, two roles (`server` / `client`) — similar to frp's `frps` + `frpc`, but unified.

### YAML Configuration

```yaml
node_id: node-a                  # Required for peer-directory service imports

# QUIC tunnel definitions
tunnels:
  - role: server               # server (listen) or client (connect)
    listen_addr: 0.0.0.0:4242  # Required for role=server: listen address
    # remote_addr: host:port   # Required for role=client: remote address

# Services exported to remote agents (local services)
exports:
  - name: my-api               # Service name
    local_addr: 127.0.0.1:8080 # Local service address
    protocol: tcp              # tcp or udp

# Services imported from remote agents (mapped to local ports)
imports:
  - name: remote-db            # Remote service name
    listen_addr: 127.0.0.1:5432 # Local listen address
    protocol: tcp               # tcp or udp
  - service: my-api@node-b      # Peer-directory form: <name>@<node_id>
    listen_addr: 127.0.0.1:9080
    protocol: tcp

# Local management API
management:
  socket_path: /run/outpostnet/outpostnet.sock

# Authentication (optional, recommended)
auth:
  token: ""                    # Shared secret, must match on both ends

# Persistence
persistence:
  dir: /var/lib/outpostnet     # Persistence directory, default /var/lib/outpostnet
  enabled: true                # Enable/disable, default true

# Prometheus metrics
metrics:
  addr: :9090                  # Metrics address, default :9090

# Health check endpoint
health_addr: :8082             # /healthz and /readyz, default :8082

# TLS configuration (optional)
tls:
  cert_file: /path/to/cert.pem
  key_file: /path/to/key.pem
  insecure: false              # Skip TLS verification (development only)
```

### Field Reference

#### `tunnels[]`

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `role` | string | Yes | `server` (listen for connections) or `client` (connect to remote) |
| `listen_addr` | string | role=server | Listen address, format `host:port` |
| `remote_addr` | string | role=client | Remote address, format `host:port` |

> **FRP mapping**: `role: server` = frps, `role: client` = frpc.

#### `exports[]`

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | string | Yes | Service name |
| `local_addr` | string | Yes | Local service address, format `host:port` |
| `protocol` | string | Yes | `tcp` or `udp` (accepted for compatibility; the agent's cross-node QUIC tunnel forwards TCP only — `udp` is not implemented there and is served as TCP) |

#### `imports[]`

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | string | Yes, unless `service` is set | Remote service name to import |
| `service` | string | No | Peer-directory service reference, format `<name>@<node_id>` |
| `listen_addr` | string | Yes | Local listen address, format `host:port` |
| `protocol` | string | Yes | `tcp` or `udp` (accepted for compatibility; the agent's cross-node QUIC tunnel forwards TCP only — `udp` is not implemented there and is served as TCP) |

`service` is additive to the static `name` form. With `service: <name>@<node_id>`, the agent keeps `listen_addr` stable and resolves the peer tunnel through the local peer directory. Missing peers stay pending and retry without exiting the process. The `outpostnet-agent` command does not watch its config file: any change, including imports and exports, takes effect on restart. (`ReloadAgent` re-points export `local_addr` in place for code that embeds the agent and calls it; `outpostnet-service` does this from its config watcher.)

#### `management`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `socket_path` | string | `/run/outpostnet/outpostnet.sock` | Unix socket for the local HTTP management API |

### Peer Directory API

When `node_id` is set, the agent listens on `management.socket_path` using HTTP over a Unix domain socket.

| Endpoint | Description |
|----------|-------------|
| `PUT /v1/peers` | Replace the full peer list. Body: `[{"node_id":"node-b","addr":"127.0.0.1:4242"}]` |
| `GET /v1/peers` | Return peer entries with tunnel status: `connected`, `reconnecting`, or `pending` |

The directory is kept in memory only: after an agent restart it is empty until the next `PUT`. The `GET` output can be sent back to `PUT` unchanged (`status` is ignored), which is how [service-migration.md](service-migration.md) restores it.

#### `auth`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `token` | string | `""` | Shared authentication secret; must match on both ends; empty string disables auth |

#### `persistence`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `dir` | string | `/var/lib/outpostnet` | Persistence file directory |
| `enabled` | bool | `true` | Enable configuration persistence |

#### `tls`

`ca_file` enables certificate authentication on both agents and service hosts.
See [node certificates](node-certificates.md) for offline provisioning, upgrade steps,
validation semantics and `GET /v1/security` counters.


| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `ca_file` | string | — | Local group CA PEM bundle; enables strict node mutual TLS; requires node_id, cert/key, and insecure=false |
| `cert_file` | string | — | TLS certificate path (node URI SAN in certificate mode) |
| `key_file` | string | — | TLS private key path |
| `insecure` | bool | `false` | Skip certificate verification (development only) |

> **Warning**: Do not use `insecure: true` in production.

### CLI Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--config <path>` | — | YAML config file path |
| `--node-id <id>` | — | Node ID override for peer-directory role arbitration |
| `--metrics-addr <addr>` | `:9090` | Metrics address (overrides config) |
| `--health-addr <addr>` | `:8082` | Health check address (overrides config) |
| `--persistence-dir <path>` | `/var/lib/outpostnet` | Persistence directory (overrides config) |
| `--observation-addr <addr>` | `127.0.0.1:17960` | Loopback OutpostRange observation endpoint; empty disables it. Needs `node_id` ([observation.md](observation.md)) |

### Group chrony/NTS subcommand

`outpostnet-agent chrony` uses the agent node/TLS settings plus a Net peer file
or management socket to render, apply, or watch group time configuration. See
[group time sync](group-time-sync.md) for flags, GNSS and systemd ordering.

### Health Check Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /healthz` | Liveness check |
| `GET /readyz` | Readiness check |
| `GET /metrics` | Prometheus metrics |

`/readyz` answers 200 only after the health and metrics servers, every `role: server` tunnel
listener and every import entry are bound. An import whose `listen_addr` is busy is logged and
retried in the background without blocking readiness. Any agent listen address may use port `0`;
the agent picks a free port, and code embedding the agent reads the bound addresses with
`Agent.BoundAddrs()` (the tests do this instead of pre-picking ports).

---

## outpostnet-service

`outpostnet-service` is the OutpostService entry point: applications dial a stable local entry
for a service identity `<service>@<node_id>`; the command reuses the agent's QUIC tunnels, peer
directory and management API underneath. Design and protocol support: [service-layer.md](service-layer.md).
Runnable two-node example: [`examples/service/`](../examples/service/README.md).
Moving an agent's `imports`/`exports` to `outpostnet-service`: [service-migration.md](service-migration.md).

The config file uses the agent schema (`node_id`, `tunnels`, `exports`, `imports`, `tls`, `auth`,
`management`, `health_addr`) plus `peers` and `mesh`, with these differences:

| Item | outpostnet-service |
|------|--------------------|
| `node_id` | Required |
| `imports[]` | Stable entries. `service: <name>` (no `@`) = **logical service**, resolved per connection from the Mesh service directory (needs `mesh.gateway_url`; `<name>` is a DNS-1123 subdomain; no `remote_region`); `service: <name>@<node_id>` = dynamic path (peer directory); `name` + `remote_region` = static path (configured client tunnel — a `tunnels` entry with `role: client` and the same `remote_region` is required, otherwise startup fails). `listen_addr` must be unique across entries (port `0` excepted); an address already in use fails startup with the bind error |
| `protocol` | `tcp` only for imports and exports; `udp` is rejected (UDP over the QUIC tunnel is not implemented) |
| `relays` | Rejected (relay forwarding stays on `outpostnet-agent`) |
| `peer_transport` | Rejected (the platform peer socket stays on `outpostnet-agent`) |
| `peers[]` | `{node_id, addr}` seed for the peer directory at startup; later changes via `PUT /v1/peers`. `node_id` must be unique and differ from this node's `node_id`; `addr` must be `host:port` (port 1-65535) |
| `mesh.gateway_url` | Local OutpostMesh REST base URL (`http(s)://host:port`). Enables the service directory and directory-driven exports (this node's registrations become export routes; a static export of the same name wins); required when any import is a logical service |
| `mesh.directory_cache_dir` | Directory for the cold-start cache `service-directory.json`; empty disables the cache |
| `management.socket_path` | Default `/run/outpostnet/service.sock` |
| `health_addr` | Default `:8083` (`/healthz`, `/readyz`) |
| `persistence`, `metrics` | Accepted for schema compatibility, not used |
| Unknown fields | Rejected |

The Service management socket also serves read-only `GET /v1/directory`:
directory counters and per-node lease validity, with no entity payloads.
See [directory observation](directory-observation.md) for fields and metrics.

Runtime changes: export `local_addr` add/change/remove applies in place when the config file
changes (`--watch-interval`, default 5s). `node_id`, tunnels, entries, auth, TLS, management,
`health_addr`, `peers` and `mesh` require a restart (the watcher logs a warning; `--node-id` /
`--health-addr` overrides are re-applied before comparing, so they do not trigger it); peer
address changes at runtime go through `PUT /v1/peers`.

| Flag | Default | Description |
|------|---------|-------------|
| `--config <path>` | — | Service YAML config (required) |
| `--node-id <id>` | — | Node ID override |
| `--health-addr <addr>` | `:8083` | Health address override |
| `--watch-interval <dur>` | `5s` | Config poll interval for in-place export changes; `0` disables |
| `--observation-addr <addr>` | `127.0.0.1:17961` | Loopback OutpostRange observation endpoint; empty disables it ([observation.md](observation.md)) |

---

## Advanced: outpostnet-server + outpostnet-sidecar

> These components are for **multi-application on a single host** — when multiple apps on the same machine need to share tunnels. Basic cross-host tunneling does not require them.

### outpostnet-server

Runs on a single host, manages service registration and routing for multiple sidecars via Unix domain socket.

```yaml
# Required: Unix socket listen path
listen: /var/run/outpostnet/server.sock

# Optional: log level, default info
log_level: info

# Optional: sidecar heartbeat timeout, default 30s
heartbeat_timeout: 30s
```

| CLI Flag | Default | Description |
|----------|---------|-------------|
| `--config <path>` | — | YAML config file path |
| `--socket <path>` | `/var/run/outpostnet/server.sock` | Unix socket path |
| `--heartbeat-timeout <duration>` | `30s` | Heartbeat timeout |

### outpostnet-sidecar

Runs alongside each application, connects to the local server to export local services or import remote services as local ports.

```yaml
# Required: server's Unix socket path
server: /var/run/outpostnet/server.sock

# Optional: unique sidecar ID, defaults to hostname
sidecar_id: my-sidecar

# Optional: heartbeat interval, default 10s
heartbeat_interval: 10s

# Exported local services
exports:
  - name: my-api
    local_port: 8080
    protocol: tcp

# Imported remote services
imports:
  - name: remote-db
    listen_port: 5432
    protocol: tcp
```

| CLI Flag | Default | Description |
|----------|---------|-------------|
| `--config <path>` | — | YAML config file path |
| `--server-socket <path>` | `/var/run/outpostnet/server.sock` | Server socket path |
| `--sidecar-id <id>` | hostname | Unique sidecar ID |
| `--heartbeat-interval <duration>` | `10s` | Heartbeat interval |

---

## Defaults Summary

| Parameter | Default |
|-----------|---------|
| agent health_addr | `:8082` |
| agent metrics addr | `:9090` |
| agent persistence dir | `/var/lib/outpostnet` |
| agent observation addr | `127.0.0.1:17960` |
| service health_addr | `:8083` |
| service management socket | `/run/outpostnet/service.sock` |
| service observation addr | `127.0.0.1:17961` |
| server socket | `/var/run/outpostnet/server.sock` |
| server heartbeat_timeout | `30s` |
| sidecar heartbeat_interval | `10s` |

## Agent peer transport

State and delivery may use the authenticated agent Unix socket instead of HTTP.
See [the peer transport guide](peer-transport.md) for configuration, relay routing, host callbacks,
end-to-end acknowledgements, outage handling and transport matrix tests.

## Priority egress budget

The top-level `egress` configuration controls the shared agent scheduler for
peer messages, service streams and relay forwarding. Configure constrained-link
capacity in bytes/second, P1's percentage of total capacity (default 30),
P0 allowlisted sources/rate/burst, chunk size (at most 64 KiB), per-peer queued
byte cap and service classes. Zero capacity keeps compatibility by disabling
pacing. Invalid budgets fail startup; changes require restart. See the complete
[configuration and scheduling rules](egress-scheduling.md) and
[D7 control-plane formula](control-plane-budget-d7.md).

Peer exchanges support `egress.no_progress_timeout` and `egress.exchange_timeout`
(duration strings). See [peer exchange timeouts](peer-transport.md#exchange-timeouts-net-115)
for defaults, class-rate derivation, local socket policy propagation and upgrade requirements.

For agents with `peer_transport.socket_path` enabled, QUIC tunnels use 250 ms
keepalives and a one-second idle timeout. This detects silent agent death within
the ADR-0010 D10 two-second recovery budget. Allow for maintenance packets in the
physical-link budget; a path that cannot sustain that liveness interval is
reported disconnected and uses failed-attempt backoff. See
[event-driven recovery and native timestamps](test-report-net129.md).
