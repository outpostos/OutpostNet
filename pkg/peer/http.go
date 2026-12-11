package peer

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

// InternalHTTPToken is only a codec compatibility value. It is never sent over
// the peer wire and is not an authentication credential. Bridge handlers must
// only be installed on a protected host socket, behind an authenticated agent.
const InternalHTTPToken = "peer-codec"

type httpMessage struct {
	Path          string
	Data          []byte
	BinaryVersion int `json:"binary_version,omitempty"`
}
type httpResult struct {
	Status        int
	Data          []byte
	BinaryVersion int `json:"binary_version,omitempty"`
}
type httpTransport struct {
	transport PeerTransport
	service   string
	classify  func(string, []byte) Class
	group     *HTTPPeerGroup
}

func HTTPClient(t PeerTransport, service string, classify func(string) Class) *http.Client {
	return HTTPClientClassified(t, service, func(path string, _ []byte) Class { return classify(path) })
}

func HTTPClientClassified(t PeerTransport, service string, classify func(string, []byte) Class) *http.Client {
	return HTTPClientClassifiedGroup(t, service, classify, nil)
}

// HTTPClientClassifiedGroup negotiates binary bodies across the whole service
// group. Existing constructors retain JSON until membership is supplied.
func HTTPClientClassifiedGroup(t PeerTransport, service string, classify func(string, []byte) Class, group *HTTPPeerGroup) *http.Client {
	return &http.Client{Transport: &httpTransport{t, service, classify, group}}
}
func (t *httpTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	data, err := io.ReadAll(io.LimitReader(r.Body, MaxFrameBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > MaxFrameBytes {
		return nil, errors.New("peer HTTP body exceeds limit")
	}
	node, err := decodeNodeAddress(r.URL.Host)
	if err != nil {
		return nil, err
	}
	encoded, err := encodeHTTP(httpMessage{Path: r.URL.Path, Data: data, BinaryVersion: 1}, t.group.binary(node))
	if err != nil {
		return nil, err
	}
	out, err := t.transport.Message(r.Context(), node, t.service, t.classify(r.URL.Path, data), encoded)
	if err != nil {
		t.group.observe(node, 0)
		return nil, err
	}
	var result httpResult
	if _, err = decodeHTTP(out, &result); err != nil {
		t.group.observe(node, 0)
		return nil, err
	}
	// Bind successful and resync metadata to the authenticated final destination.
	if result.Status < 300 || result.Status == http.StatusGone {
		var meta struct {
			Node string `json:"node_id"`
		}
		if json.Unmarshal(result.Data, &meta) != nil || meta.Node != node {
			t.group.observe(node, 0)
			return nil, errors.New("peer response node mismatch")
		}
	}
	t.group.observe(node, result.BinaryVersion)
	t.group.discover(t)
	return &http.Response{StatusCode: result.Status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(bytes.NewReader(result.Data)), ContentLength: int64(len(result.Data)), Request: r}, nil
}

// HTTPHandler keeps existing replication/delivery codecs and validation intact.
// The agent supplies Source from end-to-end TLS; incoming HTTP headers are never
// forwarded. Only this wrapper can create the inner HTTP request.
func HTTPHandler(h http.Handler) MessageHandler {
	return func(ctx context.Context, r Request) ([]byte, error) {
		if r.Source == "" {
			return nil, errors.New("peer source is not authenticated")
		}
		var msg httpMessage
		raw, err := decodeHTTP(r.Data, &msg)
		if err != nil {
			return nil, err
		}
		if msg.Path == httpCapabilitiesPath {
			return encodeHTTP(httpResult{Status: http.StatusNoContent, BinaryVersion: 1}, raw)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://host"+msg.Path, bytes.NewReader(msg.Data))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+InternalHTTPToken)
		req.Header.Set("X-Outpost-Node-ID", r.Source)
		w := &boundedResponse{header: make(http.Header)}
		h.ServeHTTP(w, req)
		if w.err != nil {
			return nil, w.err
		}
		if w.status == 0 {
			w.status = 200
		}
		return encodeHTTP(httpResult{Status: w.status, Data: w.data.Bytes(), BinaryVersion: 1}, raw)
	}
}

type boundedResponse struct {
	header http.Header
	status int
	data   bytes.Buffer
	err    error
}

func (w *boundedResponse) Header() http.Header { return w.header }
func (w *boundedResponse) WriteHeader(s int) {
	if w.status == 0 {
		w.status = s
	}
}
func (w *boundedResponse) Write(b []byte) (int, error) {
	if w.data.Len()+len(b) > MaxFrameBytes {
		w.err = errors.New("peer HTTP response exceeds limit")
		return 0, w.err
	}
	if w.status == 0 {
		w.status = 200
	}
	return w.data.Write(b)
}

// PeerURL keeps node IDs opaque to HTTP URL parsing. These addresses are codec
// labels only; HTTPClient never resolves them or opens an HTTP connection.
func PeerURL(node, path string) (string, error) {
	if node == "" {
		return "", errors.New("peer node identity is required")
	}
	return "http://node-" + hex.EncodeToString([]byte(node)) + path, nil
}
func decodeNodeAddress(host string) (string, error) {
	if !strings.HasPrefix(host, "node-") {
		return "", errors.New("invalid peer node address")
	}
	b, err := hex.DecodeString(strings.TrimPrefix(host, "node-"))
	if err != nil || len(b) == 0 {
		return "", errors.New("invalid peer node address")
	}
	return string(b), nil
}
