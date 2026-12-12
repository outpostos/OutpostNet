package tunnel

import (
	"context"
	"testing"
	"time"
)

// An address/membership event must interrupt a saturated retry timer.
func TestManagedClientAddressChangeInterruptsBackoff(t *testing.T) {
	_, addr := newTestServerWithToken(t, "test")
	failed := make(chan struct{}, 1)
	mc := NewManagedClient(ManagedClientConfig{
		ClientConfig:          ClientConfig{ServerAddr: "invalid", Token: "test"},
		InitialReconnectDelay: 30 * time.Second, MaxReconnectDelay: 30 * time.Second,
		OnStateChange: func(s ConnState) {
			if s == StateDisconnected {
				select {
				case failed <- struct{}{}:
				default:
				}
			}
		},
	}, nil)
	defer mc.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go mc.ConnectUntilReady(ctx)
	select {
	case <-failed:
	case <-time.After(time.Second):
		t.Fatal("missing failed attempt")
	}
	start := time.Now()
	if err := mc.UpdateServerAddr(ctx, addr); err != nil {
		t.Fatal(err)
	}
	for !mc.Connected() {
		if time.Since(start) > 2*time.Second {
			t.Fatal("membership address event waited for stale 30s backoff")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestManagedClientLossReconnectsImmediately(t *testing.T) {
	_, addr := newTestServerWithToken(t, "test")
	mc := NewManagedClient(ManagedClientConfig{ClientConfig: ClientConfig{ServerAddr: addr, Token: "test"}, InitialReconnectDelay: 30 * time.Second, MaxReconnectDelay: 30 * time.Second}, nil)
	defer mc.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := mc.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	mc.mu.RLock()
	conn := mc.conn
	mc.mu.RUnlock()
	before := time.Now()
	conn.CloseWithError(0, "link loss event")
	for {
		if mc.Status().ConnectedAt.After(before) && mc.Connected() {
			return
		}
		if time.Since(before) > 2*time.Second {
			t.Fatal("connection loss event waited for retry timer")
		}
		time.Sleep(time.Millisecond)
	}
}
