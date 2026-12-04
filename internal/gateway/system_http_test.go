package gateway

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestSystemHTTPReady(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	s := NewSystemHTTP(client, nil, nil)
	if err := s.Ready(context.Background()); err != nil {
		t.Fatalf("Ready before drain = %v, want nil", err)
	}

	s.BeginDrain()
	if err := s.Ready(context.Background()); err == nil {
		t.Fatal("Ready while draining = nil, want error")
	}
}

func TestSystemHTTPReadyWithoutRedis(t *testing.T) {
	s := NewSystemHTTP(nil, nil, nil)
	if err := s.Ready(context.Background()); err == nil {
		t.Fatal("Ready with nil redis = nil, want error")
	}
}

func TestSystemHTTPReadyWhenRedisUnavailable(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	s := NewSystemHTTP(client, nil, nil)
	mr.Close()
	if err := s.Ready(context.Background()); err == nil {
		t.Fatal("Ready with stopped redis = nil, want error")
	}
}
