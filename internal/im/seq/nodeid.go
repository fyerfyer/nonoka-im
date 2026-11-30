package seq

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/redis/go-redis/v9"
)

const (
	// snowflakeNodeCount is the bwmarrin/snowflake node space.
	snowflakeNodeCount = 1024
	nodeLeasePrefix    = "im:msgid:node:"
)

const (
	// DefaultNodeLeaseTTL is the Redis lease lifetime. A node may only
	// generate IDs while the lease is refreshed well inside this window.
	DefaultNodeLeaseTTL = 30 * time.Second
	// DefaultNodeLeaseRefreshInterval is how often KeepAlive renews the lease.
	// Three refreshes fit inside one TTL.
	DefaultNodeLeaseRefreshInterval = 10 * time.Second
	// DefaultNodeLeaseSafetyMargin is subtracted from the Redis TTL to obtain
	// the local validity deadline. ID generation stops before the lease can
	// expire in Redis, so another node can never acquire the same ID while
	// this process is still generating.
	DefaultNodeLeaseSafetyMargin = 10 * time.Second
)

// NodeLeaseConfig tunes lease timing. The zero value uses the production
// defaults; tests may shorten TTL and safety margin.
type NodeLeaseConfig struct {
	TTL             time.Duration
	RefreshInterval time.Duration
	SafetyMargin    time.Duration
}

// DefaultNodeLeaseConfig returns the production lease timings.
func DefaultNodeLeaseConfig() NodeLeaseConfig {
	return NodeLeaseConfig{
		TTL:             DefaultNodeLeaseTTL,
		RefreshInterval: DefaultNodeLeaseRefreshInterval,
		SafetyMargin:    DefaultNodeLeaseSafetyMargin,
	}
}

func (c NodeLeaseConfig) normalized() NodeLeaseConfig {
	if c.TTL <= 0 {
		c.TTL = DefaultNodeLeaseTTL
	}
	if c.RefreshInterval <= 0 {
		c.RefreshInterval = DefaultNodeLeaseRefreshInterval
	}
	if c.RefreshInterval >= c.TTL {
		c.RefreshInterval = c.TTL / 3
		if c.RefreshInterval <= 0 {
			c.RefreshInterval = time.Millisecond
		}
	}
	if c.SafetyMargin <= 0 {
		// Custom TTLs (usually tests) still get a safety margin instead of
		// allowing ID generation right up to the Redis expiry.
		c.SafetyMargin = DefaultNodeLeaseSafetyMargin
	}
	if c.SafetyMargin >= c.TTL {
		c.SafetyMargin = c.TTL / 2
	}
	return c
}

// NodeLease is a Redis-backed Snowflake node allocation. Two msgworker
// replicas must never generate IDs with the same node ID; a fixed node ID in
// source code is only safe for a single process.
type NodeLease struct {
	ID     int64
	key    string
	holder string
	redis  redis.UniversalClient
	log    *log.Helper
	lost   chan struct{}
	once   sync.Once

	ttl             time.Duration
	refreshInterval time.Duration
	safetyMargin    time.Duration
	// validUntil is the local UnixNano deadline. It is refreshed only after a
	// successful CAS renewal, so a stalled KeepAlive stops ID generation before
	// the Redis key can expire and be claimed by another process.
	validUntil atomic.Int64
	// released marks an intentional Release so KeepAlive exits quietly instead
	// of reporting a lost lease during graceful shutdown.
	released atomic.Bool
	// genMu fences the check-then-generate sequence against Lease/Release. It
	// guarantees that once Release returns and deletes the Redis key, no
	// in-flight NextID can still produce an ID with this node number.
	genMu sync.Mutex
}

const refreshNodeLeaseScript = `
if redis.call('get', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('pexpire', KEYS[1], ARGV[2])
return 1
`

// AcquireNodeID leases a free Snowflake node ID with production timings.
// Callers should run KeepAlive for the lifetime of the process and Release
// during graceful shutdown.
func AcquireNodeID(ctx context.Context, redisClient redis.UniversalClient, holder string, logger log.Logger) (*NodeLease, error) {
	return AcquireNodeIDWithConfig(ctx, redisClient, holder, logger, DefaultNodeLeaseConfig())
}

// AcquireNodeIDWithConfig leases a node ID using explicit timings. Tests use a
// short TTL so refresh failures can be exercised without waiting 30 seconds.
func AcquireNodeIDWithConfig(ctx context.Context, redisClient redis.UniversalClient, holder string, logger log.Logger, cfg NodeLeaseConfig) (*NodeLease, error) {
	if redisClient == nil {
		return nil, fmt.Errorf("redis is required to lease a snowflake node id")
	}
	cfg = cfg.normalized()
	lease := &NodeLease{
		holder:          holder,
		redis:           redisClient,
		log:             log.NewHelper(logger),
		lost:            make(chan struct{}),
		ttl:             cfg.TTL,
		refreshInterval: cfg.RefreshInterval,
		safetyMargin:    cfg.SafetyMargin,
	}
	for i := int64(0); i < snowflakeNodeCount; i++ {
		key := fmt.Sprintf("%s%d", nodeLeasePrefix, i)
		ok, err := redisClient.SetNX(ctx, key, holder, cfg.TTL).Result()
		if err != nil {
			return nil, fmt.Errorf("lease snowflake node %d: %w", i, err)
		}
		if ok {
			lease.ID = i
			lease.key = key
			lease.validUntil.Store(lease.nextDeadline().UnixNano())
			return lease, nil
		}
	}
	return nil, fmt.Errorf("all %d snowflake node ids are leased", snowflakeNodeCount)
}

// KeepAlive refreshes the lease until ctx is canceled. If the lease is lost,
// generation cannot be made safe automatically; the caller should treat the
// process as unhealthy and restart it to acquire a fresh node ID.
func (l *NodeLease) KeepAlive(ctx context.Context, interval time.Duration) {
	if l == nil || l.redis == nil || l.key == "" {
		return
	}
	if interval <= 0 {
		interval = l.refreshInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if l.released.Load() {
				return
			}
			// Stop before the Redis TTL expires even if the refresh call itself
			// blocks or the process was suspended.
			if l.expired() {
				l.markLost(fmt.Sprintf("local validity expired before refresh for node %d", l.ID))
				return
			}
			ok, err := l.redis.Eval(ctx, refreshNodeLeaseScript, []string{l.key}, l.holder, l.ttl.Milliseconds()).Int()
			if err != nil {
				l.log.Warnf("refresh snowflake node lease %d: %v", l.ID, err)
				if l.expired() {
					l.markLost(fmt.Sprintf("snowflake node lease %d could not be refreshed within its local validity window", l.ID))
					return
				}
				continue
			}
			if ok == 0 {
				l.markLost(fmt.Sprintf("snowflake node lease %d was lost", l.ID))
				return
			}
			l.validUntil.Store(l.nextDeadline().UnixNano())
		}
	}
}

// Lost is closed when KeepAlive observes that another process took the lease
// or the local validity window elapsed without a successful refresh. Callers
// must stop the worker: continuing to generate IDs risks collisions.
func (l *NodeLease) Lost() <-chan struct{} {
	if l == nil {
		return nil
	}
	return l.lost
}

// Valid reports whether IDs may still be generated with this lease. A nil
// lease means the caller intentionally uses a fixed node ID, which is always
// valid for a single-process deployment.
func (l *NodeLease) Valid() bool {
	if l == nil {
		return true
	}
	select {
	case <-l.lost:
		return false
	default:
	}
	until := l.validUntil.Load()
	return until > 0 && time.Now().UnixNano() < until
}

// ValidUntil returns the local validity deadline. The zero value means the
// lease is not usable.
func (l *NodeLease) ValidUntil() time.Time {
	if l == nil {
		return time.Time{}
	}
	until := l.validUntil.Load()
	if until <= 0 {
		return time.Time{}
	}
	return time.Unix(0, until)
}

func (l *NodeLease) nextDeadline() time.Time {
	return time.Now().Add(l.ttl - l.safetyMargin)
}

func (l *NodeLease) expired() bool {
	until := l.validUntil.Load()
	return until <= 0 || time.Now().UnixNano() >= until
}

func (l *NodeLease) markLost(reason string) {
	l.genMu.Lock()
	defer l.genMu.Unlock()
	if l.released.Load() {
		l.validUntil.Store(0)
		return
	}
	l.log.Errorf("%s; stopping id generation", reason)
	l.validUntil.Store(0)
	l.once.Do(func() { close(l.lost) })
}

// Release deletes the lease when this process still owns it and invalidates
// local ID generation immediately.
func (l *NodeLease) Release(ctx context.Context) {
	if l == nil || l.redis == nil || l.key == "" {
		return
	}
	// Fence generation before deleting the key. Otherwise a NextID that passed
	// its validity check could generate after another process acquired the
	// freed node ID.
	l.genMu.Lock()
	defer l.genMu.Unlock()
	l.released.Store(true)
	l.validUntil.Store(0)
	_, _ = l.redis.Eval(ctx, `
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0
`, []string{l.key}, l.holder).Result()
}
