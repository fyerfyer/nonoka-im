package runtimecache

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestInvalidatorClearsRemoteReplica(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()

	leaderCache := New(Options{})
	followerCache := New(Options{})
	leader := NewInvalidator(client, leaderCache, nil)
	follower := NewInvalidator(client, followerCache, nil)
	if leader == nil || follower == nil {
		t.Fatal("invalidator is nil")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go follower.Run(ctx)
	// Give the subscriber time to register; miniredis is local and this is the
	// only synchronization point needed for the test.
	time.Sleep(50 * time.Millisecond)

	followerCache.store("agent:7", "stale", time.Now().Add(time.Hour))
	followerCache.store("mcp:3", "stale", time.Now().Add(time.Hour))
	leader.InvalidateAgent(ctx, 7)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !followerCache.has("agent:7") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if followerCache.has("agent:7") {
		t.Fatal("remote agent cache entry was not invalidated")
	}
	if !followerCache.has("mcp:3") {
		t.Fatal("unrelated mcp cache entry was invalidated")
	}
}
