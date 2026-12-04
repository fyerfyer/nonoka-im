package gateway

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/gatewayregistry"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/redis/go-redis/v9"
)

func TestGatewayRegistryStopIsIdempotent(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	registry := NewGatewayRegistry(client, "node-1", "ws://gateway-1/ws", "gateway-1:9000",
		10*time.Millisecond, time.Second, nil, log.NewStdLogger(io.Discard))
	registry.StartHeartbeat()

	registry.Stop(context.Background())
	registry.Stop(context.Background())

	member, err := client.SIsMember(context.Background(), gatewayregistry.NodesKey, "node-1").Result()
	if err != nil {
		t.Fatalf("read registry set: %v", err)
	}
	if member {
		t.Fatal("node still registered after Stop")
	}
	if n, err := client.Exists(context.Background(), gatewayregistry.NodeKey("node-1")).Result(); err != nil {
		t.Fatalf("read node key: %v", err)
	} else if n != 0 {
		t.Fatal("node key still present after Stop")
	}
}
