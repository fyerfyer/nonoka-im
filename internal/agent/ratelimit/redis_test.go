package ratelimit

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestLimiter(t *testing.T, cfg Config) (*RedisLimiter, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedisLimiter(client, cfg), mr
}

func TestRedisLimiterRequests(t *testing.T) {
	limiter, _ := newTestLimiter(t, Config{RequestPerMinute: 2})
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		ok, _, err := limiter.Allow(ctx, 7)
		if err != nil || !ok {
			t.Fatalf("allow %d: ok=%v err=%v", i, ok, err)
		}
	}
	ok, retry, err := limiter.Allow(ctx, 7)
	if err != nil || ok {
		t.Fatalf("third allow: ok=%v err=%v", ok, err)
	}
	if retry <= 0 || retry > time.Minute {
		t.Fatalf("retry after = %v", retry)
	}
	// A different agent has its own bucket.
	if ok, _, err := limiter.Allow(ctx, 8); err != nil || !ok {
		t.Fatalf("other agent: ok=%v err=%v", ok, err)
	}
}

func TestRedisLimiterTokens(t *testing.T) {
	limiter, _ := newTestLimiter(t, Config{TokenPerMinute: 100})
	ctx := context.Background()
	if ok, _, err := limiter.Allow(ctx, 7); err != nil || !ok {
		t.Fatalf("initial allow: %v %v", ok, err)
	}
	if err := limiter.AddTokens(ctx, 7, 90); err != nil {
		t.Fatalf("add tokens: %v", err)
	}
	if ok, _, err := limiter.Allow(ctx, 7); err != nil || !ok {
		t.Fatalf("under token limit: %v %v", ok, err)
	}
	if err := limiter.AddTokens(ctx, 7, 20); err != nil {
		t.Fatalf("add tokens: %v", err)
	}
	if ok, _, err := limiter.Allow(ctx, 7); err != nil || ok {
		t.Fatalf("over token limit: %v %v", ok, err)
	}
}

func TestRedisLimiterKeysShareHashTag(t *testing.T) {
	limiter, _ := newTestLimiter(t, Config{RequestPerMinute: 1, TokenPerMinute: 1})
	reqKey, tokKey, _ := limiter.keys(42, time.Unix(1_700_000_000, 0))
	if !strings.Contains(reqKey, "{42}") || !strings.Contains(tokKey, "{42}") {
		t.Fatalf("keys are not hash-tagged: %q %q", reqKey, tokKey)
	}
	if strings.Split(reqKey, "}")[0] != strings.Split(tokKey, "}")[0] {
		t.Fatalf("hash tags differ: %q %q", reqKey, tokKey)
	}
}

func TestRedisLimiterNilClient(t *testing.T) {
	if NewRedisLimiter(nil, Config{RequestPerMinute: 1}) != nil {
		t.Fatal("expected nil limiter")
	}
}
