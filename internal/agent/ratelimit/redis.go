// Package ratelimit provides the optional cross-worker per-agent request and
// token limiter. It is intentionally independent of the agent application so
// tests and single-process deployments can substitute a no-op implementation.
package ratelimit

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Config configures one limiter. Zero limits disable that dimension. Window
// defaults to one minute.
type Config struct {
	RequestPerMinute int
	TokenPerMinute   int
	Window           time.Duration
}

type RedisLimiter struct {
	client redis.UniversalClient
	cfg    Config
}

func NewRedisLimiter(client redis.UniversalClient, cfg Config) *RedisLimiter {
	if client == nil {
		return nil
	}
	if cfg.Window <= 0 {
		cfg.Window = time.Minute
	}
	return &RedisLimiter{client: client, cfg: cfg}
}

// allowScript checks both dimensions before incrementing the request counter.
// Keys share a hash tag so Redis Cluster routes them to one slot.
var allowScript = redis.NewScript(`
local req = tonumber(redis.call('GET', KEYS[1]) or '0')
local tok = tonumber(redis.call('GET', KEYS[2]) or '0')
local ttl = redis.call('PTTL', KEYS[1])
if ttl < 0 then ttl = tonumber(ARGV[1]) end
local rpm = tonumber(ARGV[2])
local tpm = tonumber(ARGV[3])
if rpm > 0 and req >= rpm then
  return {0, ttl, req, tok}
end
if tpm > 0 and tok >= tpm then
  return {0, ttl, req, tok}
end
req = redis.call('INCR', KEYS[1])
if req == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
return {1, ttl, req, tok}
`)

func (l *RedisLimiter) Allow(ctx context.Context, agentID int64) (bool, time.Duration, error) {
	if l == nil || l.client == nil {
		return true, 0, nil
	}
	if l.cfg.RequestPerMinute <= 0 && l.cfg.TokenPerMinute <= 0 {
		return true, 0, nil
	}
	now := time.Now()
	reqKey, tokKey, ttl := l.keys(agentID, now)
	values, err := allowScript.Run(ctx, l.client, []string{reqKey, tokKey},
		ttl.Milliseconds(), l.cfg.RequestPerMinute, l.cfg.TokenPerMinute,
	).Int64Slice()
	if err != nil {
		return false, 0, err
	}
	if len(values) < 2 {
		return true, 0, nil
	}
	retryAfter := time.Duration(values[1]) * time.Millisecond
	if retryAfter <= 0 {
		retryAfter = time.Second
	}
	return values[0] == 1, retryAfter, nil
}

var addTokensScript = redis.NewScript(`
local n = redis.call('INCRBY', KEYS[1], ARGV[1])
if n == tonumber(ARGV[1]) then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return n
`)

func (l *RedisLimiter) AddTokens(ctx context.Context, agentID int64, tokens int) error {
	if l == nil || l.client == nil || tokens <= 0 || l.cfg.TokenPerMinute <= 0 {
		return nil
	}
	_, tokKey, ttl := l.keys(agentID, time.Now())
	return addTokensScript.Run(ctx, l.client, []string{tokKey}, tokens, ttl.Milliseconds()).Err()
}

func (l *RedisLimiter) keys(agentID int64, now time.Time) (reqKey, tokKey string, ttl time.Duration) {
	window := l.cfg.Window
	if window <= 0 {
		window = time.Minute
	}
	start := now.Truncate(window)
	ttl = window - now.Sub(start)
	if ttl <= 0 {
		ttl = window
	}
	bucket := strconv.FormatInt(start.Unix(), 10)
	base := fmt.Sprintf("agent:rl:{%d}:", agentID)
	return base + "req:" + bucket, base + "tok:" + bucket, ttl
}
