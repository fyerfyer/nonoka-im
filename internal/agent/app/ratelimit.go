package app

import (
	"context"
	"time"
)

// RateLimiter is the optional cross-worker per-agent limiter. Allow is called
// before every model turn and may increment the request counter; AddTokens is
// called after the provider reports usage. Implementations should fail open
// unless the deployment explicitly configures a hard ceiling.
type RateLimiter interface {
	Allow(ctx context.Context, agentID int64) (bool, time.Duration, error)
	AddTokens(ctx context.Context, agentID int64, tokens int) error
}
