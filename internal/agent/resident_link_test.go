package agent

import (
	"errors"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Shape the complete UDP path, including outer QUIC authentication, inner TLS,
// retransmissions and session maintenance. Each direction is limited to 6 Mbit/s
// at the IPv4/UDP boundary (payload plus 28 bytes per datagram). No VMs or tc.
func residentSixMbitLink(t *testing.T, target string) string {
	t.Helper()
	destination, err := net.ResolveUDPAddr("udp4", target)
	if err != nil {
		t.Fatal(err)
	}
	front, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	back, err := net.DialUDP("udp4", nil, destination)
	if err != nil {
		front.Close()
		t.Fatal(err)
	}
	var mu sync.Mutex
	var source *net.UDPAddr
	done := make(chan struct{}, 2)
	pace := func() func(int) {
		var next time.Time
		return func(n int) {
			now := time.Now()
			if next.Before(now) {
				next = now
			}
			next = next.Add(time.Duration(float64(n+28) / 750000 * float64(time.Second)))
			if delay := time.Until(next); delay > 0 {
				time.Sleep(delay)
			}
		}
	}
	go func() {
		defer func() { done <- struct{}{} }()
		delay := pace()
		var data [65535]byte
		for {
			n, addr, err := front.ReadFromUDP(data[:])
			if err != nil {
				return
			}
			mu.Lock()
			source = addr
			mu.Unlock()
			delay(n)
			if _, err = back.Write(data[:n]); err != nil && !errors.Is(err, syscall.ECONNREFUSED) {
				return
			}
		}
	}()
	go func() {
		defer func() { done <- struct{}{} }()
		delay := pace()
		var data [65535]byte
		for {
			n, err := back.Read(data[:])
			// A killed UDP listener may emit ICMP port-unreachable. The link
			// remains in place across restart; do not silently stop the shaper.
			if errors.Is(err, syscall.ECONNREFUSED) {
				continue
			}
			if err != nil {
				return
			}
			mu.Lock()
			addr := source
			mu.Unlock()
			if addr != nil {
				delay(n)
				if _, err = front.WriteToUDP(data[:n], addr); err != nil {
					return
				}
			}
		}
	}()
	t.Cleanup(func() {
		front.Close()
		back.Close()
		for range 2 {
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("6 Mbit/s link did not stop")
			}
		}
	})
	return front.LocalAddr().String()
}
