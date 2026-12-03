package imdata

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestFileShareClaimsUnconfirmedClaimExpiresQuickly(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	claims := NewFileShareClaims(client)
	ctx := context.Background()

	claimed, err := claims.ClaimShare(ctx, "file-1", "grp_1")
	if err != nil || !claimed {
		t.Fatalf("first claim = %v/%v, want true", claimed, err)
	}
	ttl, err := client.TTL(ctx, claims.key("file-1", "grp_1")).Result()
	if err != nil {
		t.Fatalf("read claim TTL: %v", err)
	}
	if ttl <= 0 || ttl > defaultFileShareClaimTTL {
		t.Fatalf("claim TTL = %v, want (0, %v]", ttl, defaultFileShareClaimTTL)
	}

	// Simulate a crash after claiming but before the OpenFGA write: the short
	// lease must expire so the next send can retry and create the share.
	mr.FastForward(defaultFileShareClaimTTL + time.Second)
	claimed, err = claims.ClaimShare(ctx, "file-1", "grp_1")
	if err != nil || !claimed {
		t.Fatalf("claim after crash lease = %v/%v, want true", claimed, err)
	}

	// A confirmed write keeps the dedup marker for the long TTL.
	claims.ConfirmShare(ctx, "file-1", "grp_1")
	ttl, err = client.TTL(ctx, claims.key("file-1", "grp_1")).Result()
	if err != nil {
		t.Fatalf("read confirmed TTL: %v", err)
	}
	if ttl <= defaultFileShareClaimTTL {
		t.Fatalf("confirmed TTL = %v, want > %v", ttl, defaultFileShareClaimTTL)
	}
	claimed, err = claims.ClaimShare(ctx, "file-1", "grp_1")
	if err != nil || claimed {
		t.Fatalf("claim after confirm = %v/%v, want false", claimed, err)
	}
}
