package authz

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisInvalidationChannel is the fixed Pub/Sub channel used for cross-replica
// authorization cache invalidation. All replicas sharing an OpenFGA store must
// subscribe to the same channel.
const RedisInvalidationChannel = "nonoka-im:authz:invalidate"

const redisInvalidationRetryInterval = time.Second

// RedisInvalidationBus implements InvalidationBus with Redis Pub/Sub. Publish
// is best effort (callers ignore its error after a successful write) and
// Subscribe reconnects when the connection drops.
type RedisInvalidationBus struct {
	client  redis.UniversalClient
	channel string
}

func NewRedisInvalidationBus(client redis.UniversalClient) *RedisInvalidationBus {
	return NewRedisInvalidationBusWithChannel(client, RedisInvalidationChannel)
}

// NewRedisInvalidationBusWithChannel allows tests or isolated deployments to
// use a channel other than RedisInvalidationChannel.
func NewRedisInvalidationBusWithChannel(client redis.UniversalClient, channel string) *RedisInvalidationBus {
	if channel == "" {
		channel = RedisInvalidationChannel
	}
	return &RedisInvalidationBus{client: client, channel: channel}
}

func (b *RedisInvalidationBus) Publish(ctx context.Context, key string) error {
	if b == nil || b.client == nil {
		return nil
	}
	return b.client.Publish(ctx, b.channel, key).Err()
}

// Subscribe blocks, delivering every invalidation message to handler until ctx
// is canceled. Transient subscription failures are retried; go-redis reconnects
// an established Pub/Sub channel on its own.
func (b *RedisInvalidationBus) Subscribe(ctx context.Context, handler func(key string)) error {
	if b == nil || b.client == nil || handler == nil {
		return nil
	}
	for {
		err := b.subscribeOnce(ctx, handler)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			return nil
		}
		timer := time.NewTimer(redisInvalidationRetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (b *RedisInvalidationBus) subscribeOnce(ctx context.Context, handler func(key string)) error {
	pubsub := b.client.Subscribe(ctx, b.channel)
	defer pubsub.Close()
	// Wait for the subscription acknowledgement before reporting readiness.
	if _, err := pubsub.Receive(ctx); err != nil {
		return fmt.Errorf("authz invalidation subscribe: %w", err)
	}
	messages := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-messages:
			if !ok {
				return nil
			}
			if msg.Channel != b.channel {
				continue
			}
			handler(msg.Payload)
		}
	}
}
