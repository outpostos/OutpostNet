package peer

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

const httpBinaryMagic = "ONH1"
const httpCapabilitiesPath = "/peer/v1/http-capabilities"

// HTTPPeerGroup gates a service's encoding on advertisements from its complete
// configured membership, including disconnected peers. A nil provider keeps
// JSON. Advertisements are learned only from authenticated transport responses;
// a failed exchange clears them. No ambiguous message is retried by this codec.
type HTTPPeerGroup struct {
	mu            sync.Mutex
	local         string
	peers         func() []string
	versions      map[string]int
	discovering   bool
	nextDiscovery time.Time
}

func NewHTTPPeerGroup(local string, peers func() []string) *HTTPPeerGroup {
	return &HTTPPeerGroup{local: local, peers: peers, versions: make(map[string]int)}
}

// SetPeers supplies membership when the owning replication engine is built.
func (g *HTTPPeerGroup) SetPeers(peers func() []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.peers = peers
	g.versions = make(map[string]int)
}

func (g *HTTPPeerGroup) binary(node string) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.peers == nil {
		return false
	}
	listed := false
	members := make(map[string]bool)
	for _, peer := range g.peers() {
		if peer == g.local {
			continue
		}
		members[peer] = true
		if peer == node {
			listed = true
		}
	}
	for peer := range g.versions {
		if !members[peer] {
			delete(g.versions, peer)
		}
	}
	if !listed {
		return false
	}
	for peer := range members {
		if g.versions[peer] != 1 {
			return false
		}
	}
	return true
}

func (g *HTTPPeerGroup) observe(node string, version int) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.versions[node] = version
}

// Discover idle members without adding a handshake to the business call's
// latency. One bounded sweep per group, at most every 30 seconds, uses legacy
// JSON and P2. Offline or old members keep JSON without blocking reachable ones.
func (g *HTTPPeerGroup) discover(t *httpTransport) {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.peers == nil || g.discovering || time.Now().Before(g.nextDiscovery) {
		g.mu.Unlock()
		return
	}
	var members []string
	for _, node := range g.peers() {
		if node != g.local && node != "" && g.versions[node] != 1 {
			members = append(members, node)
		}
	}
	if len(members) == 0 {
		g.mu.Unlock()
		return
	}
	g.discovering = true
	g.nextDiscovery = time.Now().Add(30 * time.Second)
	g.mu.Unlock()
	go func() {
		defer func() { g.mu.Lock(); g.discovering = false; g.mu.Unlock() }()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		query, _ := encodeHTTP(httpMessage{Path: httpCapabilitiesPath, BinaryVersion: 1}, false)
		for _, node := range members {
			if node == g.local || node == "" {
				continue
			}
			// Give an offline member at most one second of the bounded sweep.
			probe, stop := context.WithTimeout(ctx, time.Second)
			out, err := t.transport.Message(probe, node, t.service, P2, query)
			stop()
			var result httpResult
			if err == nil {
				_, err = decodeHTTP(out, &result)
			}
			version := 0
			if err == nil && result.Status == 204 {
				version = result.BinaryVersion
			}
			g.observe(node, version)
			if ctx.Err() != nil {
				return
			}
		}
	}()
}

// The binary codec separates a bounded JSON header from a length-prefixed raw
// body. ONH1 is the version; lengths are uint32 in network byte order. Validate
// lengths before slicing or allocating, retaining the base64-inclusive bound.
func encodeHTTP(v any, raw bool) ([]byte, error) {
	if !raw {
		return json.Marshal(v)
	}
	var data []byte
	switch x := v.(type) {
	case httpMessage:
		data, x.Data = x.Data, nil
		v = x
	case httpResult:
		data, x.Data = x.Data, nil
		v = x
	default:
		return nil, errors.New("invalid peer HTTP frame type")
	}
	meta, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(meta) > maxMetadata || uint64(len(meta))+((uint64(len(data))+2)/3)*4+10 > MaxFrameBytes {
		return nil, errors.New("peer HTTP frame exceeds byte limit")
	}
	b := make([]byte, 12+len(meta)+len(data))
	copy(b, httpBinaryMagic)
	binary.BigEndian.PutUint32(b[4:8], uint32(len(meta)))
	binary.BigEndian.PutUint32(b[8:12], uint32(len(data)))
	copy(b[12:], meta)
	copy(b[12+len(meta):], data)
	return b, nil
}

func decodeHTTP(b []byte, v any) (bool, error) {
	if !bytes.HasPrefix(b, []byte(httpBinaryMagic)) {
		if len(b) > MaxFrameBytes {
			return false, errors.New("peer HTTP frame exceeds byte limit")
		}
		return false, json.Unmarshal(b, v)
	}
	if len(b) < 12 {
		return true, errors.New("truncated peer HTTP header")
	}
	meta := uint64(binary.BigEndian.Uint32(b[4:8]))
	data := uint64(binary.BigEndian.Uint32(b[8:12]))
	if meta > maxMetadata || meta+((data+2)/3)*4+10 > MaxFrameBytes {
		return true, errors.New("peer HTTP frame exceeds byte limit")
	}
	if 12+meta+data != uint64(len(b)) {
		return true, errors.New("peer HTTP frame length mismatch")
	}
	if err := json.Unmarshal(b[12:12+meta], v); err != nil {
		return true, err
	}
	switch x := v.(type) {
	case *httpMessage:
		if x.Data != nil {
			return true, errors.New("peer HTTP header contains payload")
		}
		x.Data = b[12+meta:]
	case *httpResult:
		if x.Data != nil {
			return true, errors.New("peer HTTP header contains payload")
		}
		x.Data = b[12+meta:]
	default:
		return true, errors.New("invalid peer HTTP frame type")
	}
	return true, nil
}
