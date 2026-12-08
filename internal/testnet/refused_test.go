package testnet

import (
	"errors"
	"net"
	"syscall"
	"testing"
	"time"
)

func TestRefusedTCPOwnsPortWithoutAcceptingDials(t *testing.T) {
	addr := RefusedTCP(t)
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if c != nil {
		c.Close()
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("dial = %v, want connection refused", err)
	}
	// Ephemeral listeners must not be assigned the still-held source port.
	for i := 0; i < 32; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		got := ln.Addr().String()
		ln.Close()
		if got == addr {
			t.Fatalf("held port was allocated again: %s", addr)
		}
	}
}
