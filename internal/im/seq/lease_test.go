package seq

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/redis/go-redis/v9"
)

func newLeaseTestClient(t *testing.T) (*miniredis.Miniredis, redis.UniversalClient) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return mr, client
}

func testLeaseLogger() log.Logger { return log.NewStdLogger(io.Discard) }

// TestNodeLeaseIsExclusive verifies two live leases never share a node ID.
func TestNodeLeaseIsExclusive(t *testing.T) {
	_, client := newLeaseTestClient(t)
	ctx := context.Background()
	cfg := NodeLeaseConfig{TTL: time.Second, SafetyMargin: 200 * time.Millisecond, RefreshInterval: 100 * time.Millisecond}

	a, err := AcquireNodeIDWithConfig(ctx, client, "holder-a", testLeaseLogger(), cfg)
	if err != nil {
		t.Fatalf("acquire A: %v", err)
	}
	defer a.Release(ctx)
	b, err := AcquireNodeIDWithConfig(ctx, client, "holder-b", testLeaseLogger(), cfg)
	if err != nil {
		t.Fatalf("acquire B: %v", err)
	}
	defer b.Release(ctx)
	if a.ID == b.ID {
		t.Fatalf("two holders received node id %d", a.ID)
	}
	if !a.Valid() || !b.Valid() {
		t.Fatal("fresh leases should be valid")
	}
}

// TestNodeLeaseStolenMarksLost verifies a CAS miss immediately stops the
// generator and reports Lost.
func TestNodeLeaseStolenMarksLost(t *testing.T) {
	_, client := newLeaseTestClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := NodeLeaseConfig{TTL: time.Second, SafetyMargin: 200 * time.Millisecond, RefreshInterval: 100 * time.Millisecond}
	lease, err := AcquireNodeIDWithConfig(ctx, client, "holder", testLeaseLogger(), cfg)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer lease.Release(context.Background())

	key := fmt.Sprintf("im:msgid:node:%d", lease.ID)
	if err := client.Set(ctx, key, "thief", time.Minute).Err(); err != nil {
		t.Fatalf("steal lease: %v", err)
	}
	go lease.KeepAlive(ctx, 5*time.Millisecond)

	select {
	case <-lease.Lost():
	case <-time.After(2 * time.Second):
		t.Fatal("lease loss was not reported")
	}
	if lease.Valid() {
		t.Fatal("stolen lease must not remain locally valid")
	}
	ids := NewIDs(lease.ID, lease)
	if _, err := ids.NextID(); !errors.Is(err, ErrNodeLeaseUnavailable) {
		t.Fatalf("NextID error = %v, want ErrNodeLeaseUnavailable", err)
	}
}

// TestNodeLeaseRefreshFailureStopsBeforeTTL verifies a stalled refresh stops
// NextID at the local deadline (TTL - safety margin), not after Redis would
// have released the node ID to another process.
func TestNodeLeaseRefreshFailureStopsBeforeTTL(t *testing.T) {
	mr, client := newLeaseTestClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := NodeLeaseConfig{TTL: time.Second, SafetyMargin: 400 * time.Millisecond, RefreshInterval: 50 * time.Millisecond}
	lease, err := AcquireNodeIDWithConfig(ctx, client, "holder", testLeaseLogger(), cfg)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer lease.Release(context.Background())

	start := time.Now()
	mr.Close() // every subsequent refresh fails
	go lease.KeepAlive(ctx, 10*time.Millisecond)

	ids := NewIDs(lease.ID, lease)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := ids.NextID(); err != nil {
			if !errors.Is(err, ErrNodeLeaseUnavailable) {
				t.Fatalf("NextID error = %v, want ErrNodeLeaseUnavailable", err)
			}
			elapsed := time.Since(start)
			if elapsed >= cfg.TTL {
				t.Fatalf("ID generation stopped after %s, Redis TTL is %s", elapsed, cfg.TTL)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("NextID never stopped after refresh failures")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestNodeLeaseRefreshKeepsGenerating verifies a healthy refresh extends the
// local validity past the original window without a false Lost.
func TestNodeLeaseRefreshKeepsGenerating(t *testing.T) {
	_, client := newLeaseTestClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := NodeLeaseConfig{TTL: 400 * time.Millisecond, SafetyMargin: 150 * time.Millisecond, RefreshInterval: 50 * time.Millisecond}
	lease, err := AcquireNodeIDWithConfig(ctx, client, "holder", testLeaseLogger(), cfg)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer lease.Release(context.Background())
	go lease.KeepAlive(ctx, 25*time.Millisecond)

	ids := NewIDs(lease.ID, lease)
	time.Sleep(2 * cfg.TTL) // longer than one unrefreshed validity window
	if _, err := ids.NextID(); err != nil {
		t.Fatalf("healthy refresh stopped generation: %v", err)
	}
	select {
	case <-lease.Lost():
		t.Fatal("healthy lease reported lost")
	default:
	}
}

// TestReleaseStopsGenerationBeforeKeyIsDeleted verifies a graceful release
// invalidates the local generator and no later NextID succeeds.
func TestReleaseStopsGenerationBeforeKeyIsDeleted(t *testing.T) {
	_, client := newLeaseTestClient(t)
	ctx := context.Background()
	lease, err := AcquireNodeIDWithConfig(ctx, client, "released", testLeaseLogger(), NodeLeaseConfig{
		TTL: time.Second, SafetyMargin: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	ids := NewIDs(lease.ID, lease)
	if _, err := ids.NextID(); err != nil {
		t.Fatalf("NextID before release: %v", err)
	}
	lease.Release(ctx)
	if _, err := ids.NextID(); !errors.Is(err, ErrNodeLeaseUnavailable) {
		t.Fatalf("NextID after release error = %v, want ErrNodeLeaseUnavailable", err)
	}
}

// TestIDsWithoutLeaseAlwaysGenerate keeps the fixed-node single-process mode
// working for tests and embedders.
func TestIDsWithoutLeaseAlwaysGenerate(t *testing.T) {
	ids := NewIDs(7)
	first, err := ids.NextID()
	if err != nil {
		t.Fatalf("NextID: %v", err)
	}
	second, err := ids.NextID()
	if err != nil {
		t.Fatalf("NextID: %v", err)
	}
	if second <= first {
		t.Fatalf("IDs did not advance: first=%d second=%d", first, second)
	}
}
