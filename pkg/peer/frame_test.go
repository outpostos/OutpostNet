package peer

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRawAndLegacyFramesPreservePayloadAndErrors(t *testing.T) {
	original := Request{Node: "b", Source: "a", Service: "host", Class: P0, Data: bytes.Repeat([]byte{0, 255, 34}, 100000)}
	var raw bytes.Buffer
	if err := writeFrame(&raw, original); err != nil {
		t.Fatal(err)
	}
	if raw.Len() >= 400000 {
		t.Fatal("payload was base64 encoded", raw.Len())
	}
	var result Request
	if err := readFrame(&raw, &result); err != nil {
		t.Fatal(err)
	}
	if result.Node != original.Node || result.Source != original.Source || result.Class != P0 || !bytes.Equal(result.Data, original.Data) {
		t.Fatal("raw frame changed request")
	}
	encoded, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var legacy bytes.Buffer
	if err := binary.Write(&legacy, binary.BigEndian, uint32(len(encoded))); err != nil {
		t.Fatal(err)
	}
	legacy.Write(encoded)
	if err := readFrame(&legacy, &result); err != nil || !bytes.Equal(result.Data, original.Data) {
		t.Fatal("legacy frame", err)
	}
	var reply bytes.Buffer
	if err := writeFrame(&reply, response{Error: "remote persistence failed"}); err != nil {
		t.Fatal(err)
	}
	var out response
	if err := readFrame(&reply, &out); err != nil || out.Error != "remote persistence failed" {
		t.Fatal("remote error", out, err)
	}
}
func TestFrameBoundsBeforePayloadAllocation(t *testing.T) {
	for _, h := range [][2]uint32{{rawFrame | maxMetadata + 1, 0}, {rawFrame | 2, MaxFrameBytes}, {MaxFrameBytes + 1, 0}} {
		var b bytes.Buffer
		_ = binary.Write(&b, binary.BigEndian, h)
		var r Request
		if err := readFrame(&b, &r); err == nil || !strings.Contains(err.Error(), "limit") {
			t.Fatal("unbounded header accepted", h, err)
		}
	}
	var b bytes.Buffer
	if err := writeFrame(&b, Request{Node: "b", Service: "host", Data: make([]byte, MaxFrameBytes)}); err == nil {
		t.Fatal("former base64-inclusive limit weakened")
	}
}
func TestResidentRelayPreservesClassesAndRejectsOversizedRecords(t *testing.T) {
	var in bytes.Buffer
	for class := P0; class <= P3; class++ {
		in.WriteByte(byte(class))
		_ = binary.Write(&in, binary.BigEndian, uint32(1))
		in.WriteByte(byte(class))
	}
	var buffers [4]bytes.Buffer
	var writers [4]io.Writer
	for i := range writers {
		writers[i] = &buffers[i]
	}
	n, err := RelayResidentRecords(writers, &in)
	if n != 24 || err != io.EOF {
		t.Fatal(n, err)
	}
	for i := range buffers {
		if got := buffers[i].Bytes(); len(got) != 6 || got[0] != byte(i) || got[5] != byte(i) {
			t.Fatal("class lost", i, got)
		}
	}
	in.Write([]byte{0, 0, 1, 0, 1})
	if _, err := RelayResidentRecords(writers, &in); err == nil || err == io.EOF {
		t.Fatal("oversized record accepted", err)
	}
}

// A host may keep a generic handler's request payload after returning. Reuse in
// the agent's forwarding socket must not change that callback ownership rule.
func TestGenericUnixHandlerRetainsOwnedPayload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "owned-frame-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	received := make(chan []byte, 2)
	server, err := ListenUnix(ctx, filepath.Join(dir, "host.sock"), func(_ context.Context, r Request) ([]byte, error) { received <- r.Data; return nil, nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := NewSocketClient(filepath.Join(dir, "host.sock"))
	var retained [][]byte
	for _, value := range []byte{1, 2} {
		payload := bytes.Repeat([]byte{value}, 128<<10)
		if _, err := client.Message(ctx, "b", "host", P2, payload); err != nil {
			t.Fatal(err)
		}
		retained = append(retained, <-received)
	}
	if retained[0][0] != 1 || retained[1][0] != 2 {
		t.Fatal("generic callback payload reused")
	}
}
