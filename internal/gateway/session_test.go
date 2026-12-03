package gateway

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newMiniredisSessionManager(t *testing.T) (*SessionManager, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewSessionManager(client, "gateway-a"), mr
}

func TestReserveDeviceEnforcesGlobalDeviceCap(t *testing.T) {
	sm, _ := newMiniredisSessionManager(t)
	ctx := context.Background()
	const ttl = time.Minute

	allowed, err := sm.ReserveDevice(ctx, 1, "dev-1", "conn-1", ttl, 2)
	if err != nil || !allowed {
		t.Fatalf("first device allowed=%v err=%v", allowed, err)
	}
	allowed, err = sm.ReserveDevice(ctx, 1, "dev-2", "conn-2", ttl, 2)
	if err != nil || !allowed {
		t.Fatalf("second device allowed=%v err=%v", allowed, err)
	}
	allowed, err = sm.ReserveDevice(ctx, 1, "dev-3", "conn-3", ttl, 2)
	if err != nil {
		t.Fatalf("third device: %v", err)
	}
	if allowed {
		t.Fatal("third device must be rejected at the cap")
	}

	// Re-authenticating an existing device must succeed even at the cap.
	allowed, err = sm.ReserveDevice(ctx, 1, "dev-2", "conn-2b", ttl, 2)
	if err != nil || !allowed {
		t.Fatalf("same-device reconnect allowed=%v err=%v", allowed, err)
	}
	devices, err := sm.GetDevices(ctx, 1)
	if err != nil {
		t.Fatalf("get devices: %v", err)
	}
	if len(devices) != 2 {
		t.Fatalf("device count = %d, want 2", len(devices))
	}
	if devices["dev-2"] != sessionValue("gateway-a", "conn-2b") {
		t.Fatalf("device route = %q, want the replacement connection", devices["dev-2"])
	}

	// Another user has an independent cap.
	allowed, err = sm.ReserveDevice(ctx, 2, "dev-1", "conn-x", ttl, 2)
	if err != nil || !allowed {
		t.Fatalf("other user allowed=%v err=%v", allowed, err)
	}
}

func TestReserveDeviceSlotsExpire(t *testing.T) {
	sm, mr := newMiniredisSessionManager(t)
	ctx := context.Background()

	if allowed, err := sm.ReserveDevice(ctx, 1, "dev-1", "conn-1", 2*time.Second, 1); err != nil || !allowed {
		t.Fatalf("reserve dev-1 allowed=%v err=%v", allowed, err)
	}
	if allowed, err := sm.ReserveDevice(ctx, 1, "dev-2", "conn-2", 2*time.Second, 1); err != nil || allowed {
		t.Fatalf("dev-2 allowed=%v err=%v, want rejected", allowed, err)
	}

	mr.FastForward(3 * time.Second)
	if allowed, err := sm.ReserveDevice(ctx, 1, "dev-2", "conn-2", 2*time.Second, 1); err != nil || !allowed {
		t.Fatalf("dev-2 after expiry allowed=%v err=%v", allowed, err)
	}
}

func TestReserveDeviceFailsOpenWhenRedisIsUnavailable(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{
		Addr: mr.Addr(), MaxRetries: -1, DialTimeout: 100 * time.Millisecond,
	})
	t.Cleanup(func() { _ = client.Close() })
	sm := NewSessionManager(client, "gateway-a")
	mr.Close()

	allowed, err := sm.ReserveDevice(context.Background(), 1, "dev-1", "conn-1", time.Minute, 1)
	if err == nil {
		t.Fatal("expected a Redis error")
	}
	if allowed {
		t.Fatal("ReserveDevice must report not-allowed on infra error so callers can log/fail open explicitly")
	}

	// A disabled cap does not touch Redis at all.
	allowed, err = sm.ReserveDevice(context.Background(), 1, "dev-1", "conn-1", time.Minute, 0)
	if err != nil || !allowed {
		t.Fatalf("disabled cap allowed=%v err=%v", allowed, err)
	}
}

func TestSetSessionReturnsReplacedConnection(t *testing.T) {
	sm, _ := newMiniredisSessionManager(t)
	ctx := context.Background()
	old, err := sm.SetSession(ctx, 1, "dev-1", "conn-1", time.Minute)
	if err != nil || old != "" {
		t.Fatalf("first SetSession old=%q err=%v", old, err)
	}
	old, err = sm.SetSession(ctx, 1, "dev-1", "conn-2", time.Minute)
	if err != nil {
		t.Fatalf("second SetSession: %v", err)
	}
	if old != sessionValue("gateway-a", "conn-1") {
		t.Fatalf("replaced value=%q want %q", old, sessionValue("gateway-a", "conn-1"))
	}
	devices, err := sm.GetDevices(ctx, 1)
	if err != nil {
		t.Fatalf("get devices: %v", err)
	}
	if devices["dev-1"] != sessionValue("gateway-a", "conn-2") {
		t.Fatalf("route=%q want replacement", devices["dev-1"])
	}
}

func TestSessionNodeID_BackwardCompatible(t *testing.T) {
	for value, want := range map[string]string{
		"gateway-a":        "gateway-a",
		"gateway-b|conn-1": "gateway-b",
	} {
		if got := sessionNodeID(value); got != want {
			t.Fatalf("sessionNodeID(%q)=%q, want %q", value, got, want)
		}
	}
}
