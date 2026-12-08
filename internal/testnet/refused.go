// Package testnet supplies loopback fixtures that keep ownership of their ports.
package testnet

import (
	"net"
	"testing"
)

// RefusedTCP returns the source address of a held TCP connection. Its port is
// owned by an established socket, rather than a listener: new dials are refused
// and the OS keeps the source port allocated. Keep both ends alive until cleanup.
// A merely bound, unconnected socket drops SYNs on macOS instead of refusing.
func RefusedTCP(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	remote, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { remote.Close() })
	return conn.LocalAddr().String()
}
