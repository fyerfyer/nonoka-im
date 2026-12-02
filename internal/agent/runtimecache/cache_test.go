package runtimecache

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestCacheHitAndTTL(t *testing.T) {
	cache := New(Options{AgentTTL: 20 * time.Millisecond})
	var loads atomic.Int64
	load := func(context.Context) (any, error) {
		loads.Add(1)
		return "value", nil
	}
	for i := 0; i < 3; i++ {
		value, err := cache.get(context.Background(), "agent", "agent:1", cache.opts.AgentTTL, load)
		if err != nil || value != "value" {
			t.Fatalf("get = %v, %v", value, err)
		}
	}
	if loads.Load() != 1 {
		t.Fatalf("loads = %d, want 1", loads.Load())
	}
	time.Sleep(30 * time.Millisecond)
	if _, err := cache.get(context.Background(), "agent", "agent:1", cache.opts.AgentTTL, load); err != nil {
		t.Fatalf("get after ttl: %v", err)
	}
	if loads.Load() != 2 {
		t.Fatalf("loads after ttl = %d, want 2", loads.Load())
	}
}

func TestCacheInvalidationIsolation(t *testing.T) {
	cache := New(Options{})
	store := func(key string) {
		cache.store(key, key, time.Now().Add(time.Hour))
	}
	store("agent:1")
	store("agent:10")
	store("version:1:2")
	store("version:10:2")
	store("model:1:3")
	store("mcp:1")
	store("mcp:10")
	store("mcp:1:tool:t")

	cache.InvalidateAgent(1)
	if cache.has("agent:1") {
		t.Fatal("agent:1 not invalidated")
	}
	if !cache.has("agent:10") {
		t.Fatal("agent:10 was incorrectly invalidated")
	}
	if cache.has("model:1:3") {
		t.Fatal("model for agent 1 not invalidated")
	}
	if !cache.has("version:10:2") {
		t.Fatal("version for agent 10 was incorrectly invalidated")
	}

	cache.InvalidateMCP(1)
	if cache.has("mcp:1") {
		t.Fatal("mcp:1 not invalidated")
	}
	if cache.has("mcp:1:tool:t") {
		t.Fatal("mcp tool not invalidated")
	}
	if !cache.has("mcp:10") {
		t.Fatal("mcp:10 was incorrectly invalidated")
	}
}

func (c *Cache) has(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.entries[key]
	return ok
}

func TestCacheDoesNotStoreResultAfterInvalidation(t *testing.T) {
	cache := New(Options{})
	loadStarted := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = cache.get(context.Background(), "agent", "agent:1", time.Hour, func(context.Context) (any, error) {
			close(loadStarted)
			<-release
			return "stale", nil
		})
	}()
	<-loadStarted
	cache.InvalidateAgent(1)
	close(release)
	<-done
	if cache.has("agent:1") {
		t.Fatal("result loaded across an invalidation was stored")
	}
}
