package authz

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRedisInvalidationBusPublishSubscribe(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	bus := NewRedisInvalidationBus(client)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	received := make(chan string, 4)
	done := make(chan error, 1)
	go func() {
		done <- bus.Subscribe(ctx, func(key string) {
			received <- key
		})
	}()

	// Wait for the subscription acknowledgement instead of racing Publish.
	deadline := time.Now().Add(2 * time.Second)
	for {
		counts, err := client.PubSubNumSub(ctx, RedisInvalidationChannel).Result()
		if err == nil && counts[RedisInvalidationChannel] > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscription did not become active: err=%v counts=%v", err, counts)
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := bus.Publish(ctx, "user:1|can_read|file:f"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	select {
	case got := <-received:
		if want := "user:1|can_read|file:f"; got != want {
			t.Fatalf("received %q, want %q", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for invalidation")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Subscribe did not stop after context cancellation")
	}
}
