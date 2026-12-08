package peer

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"strings"
	"testing"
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
