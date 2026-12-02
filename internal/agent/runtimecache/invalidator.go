package runtimecache

import (
	"context"
	"encoding/json"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/redis/go-redis/v9"
)

const invalidateChannel = "agent:runtime:invalidate"

type invalidateMessage struct {
	Scope   string `json:"scope"`
	AgentID int64  `json:"agent_id,omitempty"`
	MCPID   uint64 `json:"mcp_id,omitempty"`
}

// Invalidator publishes best-effort cache invalidation to every replica and
// always clears this process first. Redis pub/sub is fire-and-forget; the cache
// TTL is the correctness backstop when a message is missed.
type Invalidator struct {
	client redis.UniversalClient
	cache  *Cache
	log    *log.Helper
}

func NewInvalidator(client redis.UniversalClient, cache *Cache, logger log.Logger) *Invalidator {
	if client == nil && cache == nil {
		return nil
	}
	if logger == nil {
		logger = log.DefaultLogger
	}
	return &Invalidator{client: client, cache: cache, log: log.NewHelper(logger)}
}

func (i *Invalidator) InvalidateAgent(ctx context.Context, id int64) {
	if i == nil {
		return
	}
	i.cache.InvalidateAgent(id)
	i.publish(ctx, invalidateMessage{Scope: "agent", AgentID: id})
}

func (i *Invalidator) InvalidateMCP(ctx context.Context, id uint64) {
	if i == nil {
		return
	}
	i.cache.InvalidateMCP(id)
	i.publish(ctx, invalidateMessage{Scope: "mcp", MCPID: id})
}

func (i *Invalidator) InvalidateModel(ctx context.Context) {
	if i == nil {
		return
	}
	i.cache.InvalidateModel()
	i.publish(ctx, invalidateMessage{Scope: "model"})
}

func (i *Invalidator) publish(ctx context.Context, message invalidateMessage) {
	if i == nil || i.client == nil {
		return
	}
	payload, err := json.Marshal(message)
	if err != nil {
		return
	}
	publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := i.client.Publish(publishCtx, invalidateChannel, payload).Err(); err != nil {
		i.log.Warnf("publish runtime cache invalidation: %v", err)
	}
}

// Run subscribes to invalidation messages until ctx is canceled. A failed
// subscription is retried so a Redis restart does not permanently disable
// cross-replica invalidation.
func (i *Invalidator) Run(ctx context.Context) {
	if i == nil || i.client == nil {
		return
	}
	for ctx.Err() == nil {
		pubsub := i.client.Subscribe(ctx, invalidateChannel)
		i.consume(ctx, pubsub.Channel())
		_ = pubsub.Close()
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (i *Invalidator) consume(ctx context.Context, channel <-chan *redis.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case message, ok := <-channel:
			if !ok {
				return
			}
			var payload invalidateMessage
			if err := json.Unmarshal([]byte(message.Payload), &payload); err != nil {
				continue
			}
			switch payload.Scope {
			case "agent":
				i.cache.InvalidateAgent(payload.AgentID)
			case "mcp":
				i.cache.InvalidateMCP(payload.MCPID)
			case "model":
				i.cache.InvalidateModel()
			}
		}
	}
}
